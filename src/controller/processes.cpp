#include "controller.hpp"
#include "../common/signals.hpp"

#include <cstring>
#include <signal.h>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

extern char** environ;

void Controller::configureNode(const NodeInfo& node, const Topology& view, bool require_idle){
    std::string version = std::to_string(next_request_id_++);
    zmq::socket_t admin(context_, zmq::socket_type::dealer);
    configureSocket(admin, false);
    admin.connect(node.endpoint);
    std::string parent = node.parent == -1 ? endpoint_ : view.getNode(node.parent).endpoint;
    Message command = makeMessage({"CONFIG", version, std::to_string(node.id), parent,
                                  std::to_string(node.left), std::to_string(node.right),
                                  std::to_string(heartbit_time_), heartbit_epoch_, require_idle ? "1" : "0"});
    auto deadline = Clock::now() + request_timeout;
    bool sent = false;
    while (!stop_requested && Clock::now() < deadline) {
        if (!sent) sent = trySend(admin, command);
        Message response;
        if (receive(admin, response) && response.size() >= 3 &&
            response[1].to_string() == version && response[2].to_string() == std::to_string(node.id)) {
            if (response[0].to_string() == "CONFIG_OK") return;
            throw std::runtime_error(response.size() == 4 ? response[3].to_string() : "Configuration failed");
        }
        pump();
    }
    throw std::runtime_error("Node is unavailable");
}

pid_t Controller::createNode(int id){
    if (!topology_ok_) throw std::runtime_error("Reconfiguration incomplete; restart Controller");
    if (id == -1) throw std::invalid_argument("ID cannot be -1");
    int parent_id = topology_.findParent(id);
    if (parent_id != -1 && !pingNode(parent_id)) throw std::runtime_error("Parent is unavailable");

    std::string generation = std::to_string(next_request_id_++);
    std::string id_str = std::to_string(id);
    std::string controller_pid = std::to_string(getpid());
    std::string parent_endpoint = parent_id == -1 ? endpoint_ : topology_.getNode(parent_id).endpoint;
    char* argv[] = {worker_program_.data(), id_str.data(), parent_endpoint.data(),
                    generation.data(), controller_pid.data(), nullptr};

    pid_t pid = -1;
    int result = posix_spawn(&pid, worker_program_.c_str(), nullptr, nullptr, argv, environ);
    if (result != 0) throw std::runtime_error(std::strerror(result));

    bool parent_changed = false;
    bool inserted = false;
    bool tracked = false;
    try {
        children_.insert(pid);
        tracked = true;
        Message ready = waitReply("READY", generation, id);
        if (ready.size() != 5) throw std::runtime_error("Worker startup timeout");
        NodeInfo node;
        node.id = id;
        node.parent = parent_id;
        node.pid = pid;
        node.endpoint = ready[4].to_string();
        configureNode(node, topology_);
        if (parent_id != -1) {
            NodeInfo parent = topology_.getNode(parent_id);
            if (id < parent_id) parent.left = id;
            else parent.right = id;
            parent_changed = true;
            configureNode(parent, topology_);
        }
        topology_.insert(node);
        inserted = true;
        heartbits_[id] = {Clock::now(), false};
        if (!pingNode(id)) throw std::runtime_error("Worker route is unavailable");
    }
    catch (...) {
        if (inserted) topology_.erase(id);
        heartbits_.erase(id);
        if (parent_changed) {
            try { configureNode(topology_.getNode(parent_id), topology_); }
            catch (...) { topology_ok_ = false; }
        }
        if (!tracked) {
            kill(pid, SIGKILL);
            while (waitpid(pid, nullptr, 0) == -1 && errno == EINTR) {}
        }
        else stopProcesses(pid);
        throw;
    }
    return pid;
}

void Controller::removeNode(int id){
    if (!topology_ok_) throw std::runtime_error("Reconfiguration incomplete; restart Controller");
    NodeInfo removed = topology_.getNode(id);
    if (!pingNode(id)) throw std::runtime_error("Node is unavailable");
    if (!exec_requests_.empty()) throw std::runtime_error("Network is busy; wait for EXEC results");

    Topology next = topology_;
    next.erase(id);
    std::vector<int> changed;
    for (const auto& [other_id, node] : next.getNodes()) {
        const NodeInfo& old = topology_.getNode(other_id);
        if (node.parent != old.parent || node.left != old.left || node.right != old.right)
            changed.push_back(other_id);
    }

    bool applying = false;
    try {
        configureNode(removed, topology_, true);
        for (int other_id : changed) configureNode(topology_.getNode(other_id), topology_, true);
        applying = true;
        for (int other_id : changed) configureNode(next.getNode(other_id), next);
        for (int other_id : changed) {
            if (!pingNode(other_id, &next)) throw std::runtime_error("New route is unavailable");
        }
    }
    catch (...) {
        bool restored = true;
        for (int other_id : changed) {
            if (!applying) break;
            try { configureNode(topology_.getNode(other_id), topology_); }
            catch (...) { restored = false; }
        }
        topology_ok_ = restored;
        if (!restored) throw std::runtime_error("Reconfiguration rollback failed; restart Controller");
        throw;
    }
    topology_.swap(next);
    heartbits_.erase(id);
    stopProcesses(removed.pid);
}

void Controller::reapChildren(){
    for (auto child = children_.begin(); child != children_.end();) {
        pid_t pid = *child;
        pid_t result = waitpid(pid, nullptr, WNOHANG);
        if (result != pid && !(result == -1 && errno == ECHILD)) { ++child; continue; }
        child = children_.erase(child);
        for (const auto& [id, node] : topology_.getNodes()) {
            if (node.pid != pid) continue;
            for (auto it = exec_requests_.begin(); it != exec_requests_.end();) {
                std::string request = it->first;
                bool affected = topology_.isDescendant(it->second.id, id);
                ++it;
                if (affected) execError(request, "Node is unavailable");
            }
        }
    }
}

void Controller::stopProcesses(pid_t pid) noexcept{
    if (pid != -1 && !children_.count(pid)) return;
    for (pid_t child : children_) if (pid == -1 || child == pid) kill(child, SIGTERM);
    auto deadline = Clock::now() + std::chrono::milliseconds(500);
    while (Clock::now() < deadline) {
        for (auto it = children_.begin(); it != children_.end();) {
            if (pid != -1 && *it != pid) { ++it; continue; }
            pid_t result = waitpid(*it, nullptr, WNOHANG);
            if (result == *it || (result == -1 && errno == ECHILD)) it = children_.erase(it);
            else ++it;
        }
        if (pid == -1 ? children_.empty() : !children_.count(pid)) return;
        if (pid != -1) { try { pump(5); } catch (...) {} }
        else std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    for (pid_t child : children_) if (pid == -1 || child == pid) kill(child, SIGKILL);
    for (auto it = children_.begin(); it != children_.end();) {
        if (pid != -1 && *it != pid) { ++it; continue; }
        while (waitpid(*it, nullptr, 0) == -1 && errno == EINTR) {}
        it = children_.erase(it);
    }
}
