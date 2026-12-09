#pragma once
#include <zmq.hpp>
#include <map>
#include <set>
#include <string>
#include <cstdint>
#include "topology.hpp"
#include "../common/transport.hpp"

class Controller {
private:
    struct ExecRequest {
        int id;
        Clock::time_point deadline;
    };
    struct HeartbitState {
        Clock::time_point last_seen;
        bool unavailable = false;
    };

    zmq::context_t context_;
    zmq::socket_t socket_;
    Topology topology_;
    std::set<pid_t> children_;
    std::map<std::string, ExecRequest> exec_requests_;
    std::map<int, HeartbitState> heartbits_;
    std::string endpoint_;
    std::string worker_program_;
    std::uint64_t next_request_id_ = 1;
    int heartbit_time_ = 0;
    std::string heartbit_epoch_;
    bool topology_ok_ = true;

    std::string input_buffer_;

    Message pump(int timeout = 10, const std::string& request = "");
    void handleMessage(Message parts);
    void checkTimers();
    void reapChildren();
    bool sendRequest(Message& parts, int root);
    Message waitReply(const std::string& type, const std::string& request, int id);
    bool pingNode(int id, const Topology* view = nullptr);
    pid_t createNode(int id);
    void execNode(int id, std::string text, std::string pattern);
    void execError(const std::string& request, const std::string& error);
    void startHeartbit(int time);
    void removeNode(int id);
    void configureNode(const NodeInfo& node, const Topology& view, bool require_idle = false);
    void stopProcesses(pid_t pid = -1) noexcept;
    bool readLine(std::string& line);

public:
    explicit Controller(const std::string& worker_program);
    ~Controller();
    void run();
};
