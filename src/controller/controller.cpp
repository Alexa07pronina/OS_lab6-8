#include "controller.hpp"
#include "../common/signals.hpp"

#include <algorithm>
#include <iostream>
#include <stdexcept>
#include <utility>

Controller::Controller(const std::string& worker_program)
    : context_(1), socket_(context_, zmq::socket_type::router),
      worker_program_(worker_program)
    {
    configureSocket(socket_, true);
    socket_.bind("tcp://127.0.0.1:*");
    endpoint_ = socket_.get(zmq::sockopt::last_endpoint);
}

Controller::~Controller(){ stopProcesses(); }

void Controller::handleMessage(Message parts){
    if (parts.size() < 4) return;
    std::string type = parts[1].to_string();
    std::string request = parts[2].to_string();
    int id = std::stoi(parts[3].to_string());

    if (type == "HEARTBEAT") {
        auto it = heartbits_.find(id);
        if (it != heartbits_.end() && request == heartbit_epoch_) {
            it->second.last_seen = Clock::now();
            it->second.unavailable = false;
        }
        return;
    }
    auto it = exec_requests_.find(request);
    if (it == exec_requests_.end() || it->second.id != id) return;
    if (type == "EXEC_OK" && parts.size() == 5) {
        std::string result = parts[4].to_string();
        std::cout << "Ok:" << id << ":" << (result == "-1" ? " " : "") << result << std::endl;
        exec_requests_.erase(it);
    }
    else if ((type == "EXEC_ERROR" || type == "ROUTE_ERROR") && parts.size() == 5)
        execError(request, parts[4].to_string());
}

void Controller::execError(const std::string& request, const std::string& error){
    auto it = exec_requests_.find(request);
    if (it == exec_requests_.end()) return;
    std::cout << "Error:" << it->second.id << ": " << error << std::endl;
    exec_requests_.erase(it);
}

void Controller::checkTimers(){
    auto now = Clock::now();
    for (auto it = exec_requests_.begin(); it != exec_requests_.end();) {
        if (now >= it->second.deadline) {
            std::string request = it->first;
            ++it;
            execError(request, "Execution timeout");
        }
        else ++it;
    }
    if (heartbit_time_ == 0) return;
    for (auto& [id, state] : heartbits_) {
        if (!state.unavailable &&
            now - state.last_seen >= std::chrono::milliseconds(4LL * heartbit_time_)) {
            std::cout << "Heartbit: node " << id << " is unavailable now" << std::endl;
            state.unavailable = true;
        }
    }
}

Message Controller::pump(int timeout, const std::string& request){
    Message reply;
    if (heartbit_time_ > 0) timeout = std::min(timeout, heartbit_time_);
    zmq::pollitem_t item = {socket_.handle(), 0, ZMQ_POLLIN, 0};
    try { zmq::poll(&item, 1, std::chrono::milliseconds(timeout)); }
    catch (const zmq::error_t& e) { if (e.num() != EINTR) throw; }
    for (int i = 0; i < 64; i++) {
        Message parts;
        if (!receive(socket_, parts)) break;
        if (!request.empty() && parts.size() >= 4 && parts[2].to_string() == request && reply.empty())
            reply = std::move(parts);
        else handleMessage(std::move(parts));
    }
    reapChildren();
    checkTimers();
    return reply;
}

bool Controller::sendRequest(Message& parts, int root){
    if (root == -1) return false;
    auto deadline = Clock::now() + request_timeout;
    auto expires = std::chrono::duration_cast<std::chrono::milliseconds>(deadline.time_since_epoch()).count();
    addPart(parts, std::to_string(expires));
    addRoute(parts, root);
    while (!stop_requested && Clock::now() < deadline) {
        if (trySend(socket_, parts)) return true;
        pump();
    }
    return false;
}

Message Controller::waitReply(const std::string& type, const std::string& request, int id){
    auto deadline = Clock::now() + request_timeout;
    while (!stop_requested && Clock::now() < deadline) {
        Message reply = pump(10, request);
        if (reply.size() >= 4 && reply[3].to_string() == std::to_string(id)) {
            if (reply[1].to_string() == type) return reply;
            if (reply[1].to_string() == "ROUTE_ERROR") break;
        }
    }
    return {};
}

bool Controller::pingNode(int id, const Topology* view){
    const Topology& tree = view ? *view : topology_;
    if (!tree.contains(id)) throw std::runtime_error("Not found");
    std::string request = std::to_string(next_request_id_++);
    Message parts = makeMessage({"PING", request, std::to_string(id)});
    return sendRequest(parts, tree.getRootId()) && !waitReply("PONG", request, id).empty();
}
