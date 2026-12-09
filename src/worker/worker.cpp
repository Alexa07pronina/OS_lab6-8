#include "worker.hpp"
#include "../common/search.hpp"
#include "../common/signals.hpp"

#include <algorithm>
#include <set>
#include <stdexcept>
#include <utility>

Worker::Worker(int id, const std::string& parentEndpoint)
    : id_(id), context_(1),
    parent_socket_(context_, zmq::socket_type::dealer),
    children_socket_(context_, zmq::socket_type::router),
    parent_endpoint_(parentEndpoint)
    {
    configureSocket(parent_socket_, false);
    configureSocket(children_socket_, true);
    children_socket_.bind("tcp://127.0.0.1:*");
    parent_socket_.set(zmq::sockopt::routing_id, std::to_string(id_));
    parent_socket_.connect(parentEndpoint);
}

bool Worker::queueMessage(bool to_parent, Message& parts, Clock::time_point deadline){
    std::size_t size = messageSize(parts);
    if (outbox_.bytes + size > max_outbox_bytes) return false;
    auto& outbox = to_parent ? outbox_.parent : outbox_.children;
    outbox.push_back({std::move(parts), deadline});
    outbox_.bytes += size;
    return true;
}

void Worker::flushOutgoing(){
    for (bool to_parent : {true, false}) {
        auto& outbox = to_parent ? outbox_.parent : outbox_.children;
        auto& socket = to_parent ? parent_socket_ : children_socket_;
        std::set<std::string> blocked;
        for (auto it = outbox.begin(); it != outbox.end();) {
            std::string route = to_parent ? "" : it->parts[0].to_string();
            bool expired = Clock::now() >= it->deadline;
            if (expired || (!blocked.count(route) && trySend(socket, it->parts))) {
                outbox_.bytes -= messageSize(it->parts);
                it = outbox.erase(it);
            }
            else {
                blocked.insert(route);
                ++it;
            }
        }
    }
}

void Worker::forwardFromChild(){
    Message parts;
    if (!receive(children_socket_, parts) || parts.size() < 2) return;
    if (parts[1].to_string() == "CONFIG") {
        handleAdmin(std::move(parts));
        return;
    }
    parts.erase(parts.begin());
    if (parts[0].to_string() == "HEARTBEAT") {
        trySend(parent_socket_, parts);
        return;
    }
    if (!queueMessage(true, parts)) throw std::runtime_error("Reply outbox is full");
}

void Worker::handleAdmin(Message parts){
    if (parts.size() != 10) return;
    std::string route = parts[0].to_string();
    std::string version = parts[2].to_string();
    Message response;
    try {
        auto number = std::stoull(version);
        if (std::stoi(parts[3].to_string()) != id_) throw std::runtime_error("Wrong node");
        if (number < config_version_) throw std::runtime_error("Stale configuration");
        if (number > config_version_) {
            std::string endpoint = parts[4].to_string();
            bool changing_parent = endpoint != parent_endpoint_;
            bool require_idle = parts[9].to_string() == "1" || changing_parent;
            if (require_idle && (exec_.future.valid() || !exec_.queue.empty() || !exec_.reply.parts.empty()))
                throw std::runtime_error("Node is busy");
            int left = std::stoi(parts[5].to_string());
            int right = std::stoi(parts[6].to_string());
            int time = std::stoi(parts[7].to_string());
            std::string epoch = parts[8].to_string();
            if ((left != -1 && left >= id_) || (right != -1 && right <= id_))
                throw std::runtime_error("Invalid BST links");
            if (changing_parent) {
                if (!outbox_.parent.empty()) throw std::runtime_error("Node is busy");
                parent_socket_.connect(endpoint);
                parent_socket_.disconnect(parent_endpoint_);
                parent_endpoint_ = std::move(endpoint);
            }
            left_id_ = left;
            right_id_ = right;
            if (time != heartbit_.time || epoch != heartbit_.epoch) {
                heartbit_.time = time;
                heartbit_.epoch = std::move(epoch);
                heartbit_.next = Clock::now() + std::chrono::milliseconds(time);
            }
            config_version_ = number;
        }
        response = makeMessage({route, "CONFIG_OK", version, std::to_string(id_)});
    }
    catch (const std::exception& e) {
        response = makeMessage({route, "CONFIG_ERROR", version, std::to_string(id_), e.what()});
    }
    if (!queueMessage(false, response, Clock::now() + request_timeout))
        throw std::runtime_error("Admin outbox is full");
}

void Worker::handleFromParent(){
    Message parts;
    if (!receive(parent_socket_, parts) || parts.size() < 4) return;
    auto deadline = Clock::time_point(std::chrono::milliseconds(std::stoll(parts.back().to_string())));
    if (Clock::now() >= deadline) return;
    int target_id = std::stoi(parts[2].to_string());
    if (target_id != id_) {
        int child_id = target_id < id_ ? left_id_ : right_id_;
        if (child_id != -1) {
            addRoute(parts, child_id);
            if (queueMessage(false, parts, deadline)) return;
            parts.erase(parts.begin());
        }
        Message error = makeMessage({"ROUTE_ERROR", parts[1].to_string(),
                                    parts[2].to_string(), "Node is unavailable"});
        if (!queueMessage(true, error)) throw std::runtime_error("Outbox is full");
        return;
    }

    std::string type = parts[0].to_string();
    if (type == "PING" && parts.size() == 4) {
        parts.pop_back();
        parts[0] = zmq::message_t("PONG", 4);
        if (!queueMessage(true, parts)) throw std::runtime_error("Outbox is full");
    }
    else if (type == "HEARTBIT" && parts.size() == 5) {
        if (!heartbit_.epoch.empty() && std::stoull(parts[1].to_string()) < std::stoull(heartbit_.epoch)) return;
        heartbit_.time = std::stoi(parts[3].to_string());
        heartbit_.epoch = parts[1].to_string();
        heartbit_.next = Clock::now() + std::chrono::milliseconds(heartbit_.time);
    }
    else if (type == "EXEC" && parts.size() == 6) {
        std::size_t size = parts[3].size() + parts[4].size();
        if (parts[3].size() > max_text_size || parts[4].size() > max_text_size ||
            exec_.queue.size() >= 32 || exec_.queued_bytes + size > max_queue_bytes) {
            Message response = makeMessage({"EXEC_ERROR", parts[1].to_string(),
                                    std::to_string(id_), "Execution queue is full or input is too large"});
            if (!queueMessage(true, response)) throw std::runtime_error("Outbox is full");
        }
        else {
            ExecJob job{parts[1].to_string(), parts[3].to_string(), parts[4].to_string()};
            exec_.queue.push_back(std::move(job));
            exec_.queued_bytes += size;
        }
    }
}

void Worker::prepareExecReply(const std::string& type, const std::string& result){
    exec_.reply.parts = makeMessage({type, exec_.request_id, std::to_string(id_)});
    addPart(exec_.reply.parts, result);
    exec_.reply.deadline = Clock::now() + exec_timeout;
}

void Worker::updateExec(){
    if (exec_.future.valid() &&
        exec_.future.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
        try { prepareExecReply("EXEC_OK", exec_.future.get()); }
        catch (const std::exception& e) { prepareExecReply("EXEC_ERROR", e.what()); }
    }
    if (!exec_.reply.parts.empty()) {
        if (Clock::now() >= exec_.reply.deadline ||
            queueMessage(true, exec_.reply.parts, exec_.reply.deadline)) exec_.reply.parts.clear();
        else return;
    }
    if (exec_.future.valid() || exec_.queue.empty()) return;
    ExecJob job = std::move(exec_.queue.front());
    exec_.queue.pop_front();
    exec_.queued_bytes -= job.text.size() + job.pattern.size();
    exec_.request_id = std::move(job.request_id);
    try {
        exec_.future = std::async(std::launch::async, searchSubstring,
                                  std::move(job.text), std::move(job.pattern));
    }
    catch (const std::exception& e) { prepareExecReply("EXEC_ERROR", e.what()); }
}

void Worker::sendHeartbit(){
    auto now = Clock::now();
    if (heartbit_.time == 0 || now < heartbit_.next) return;
    Message parts = makeMessage({"HEARTBEAT", heartbit_.epoch, std::to_string(id_)});
    trySend(parent_socket_, parts);
    auto period = std::chrono::milliseconds(heartbit_.time);
    auto periods = (now - heartbit_.next) / period + 1;
    heartbit_.next += period * periods;
}

void Worker::run(const std::string& generation){
    std::string endpoint = children_socket_.get(zmq::sockopt::last_endpoint);
    Message ready = makeMessage({"READY", generation, std::to_string(id_), endpoint});
    if (!queueMessage(true, ready)) throw std::runtime_error("Cannot queue READY");
    while (!stop_requested) {
        sendHeartbit();
        flushOutgoing();
        zmq::pollitem_t items[] = {
            {parent_socket_.handle(), 0, ZMQ_POLLIN, 0},
            {children_socket_.handle(), 0, ZMQ_POLLIN, 0}
        };
        int delay = 10;
        if (heartbit_.time > 0) {
            auto remaining = std::chrono::ceil<std::chrono::milliseconds>(heartbit_.next - Clock::now());
            remaining = std::clamp(remaining, std::chrono::milliseconds(0), std::chrono::milliseconds(10));
            delay = static_cast<int>(remaining.count());
        }
        try { zmq::poll(items, 2, std::chrono::milliseconds(delay)); }
        catch (const zmq::error_t& e) { if (e.num() == EINTR) continue; throw; }
        if (items[0].revents & ZMQ_POLLIN) handleFromParent();
        if (items[1].revents & ZMQ_POLLIN) forwardFromChild();
        updateExec();
        sendHeartbit();
    }
}
