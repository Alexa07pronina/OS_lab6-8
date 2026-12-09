#pragma once
#include <zmq.hpp>
#include <cstdint>
#include <deque>
#include <future>
#include <string>
#include "../common/transport.hpp"

class Worker{
    private:
        struct ExecJob {
            std::string request_id;
            std::string text;
            std::string pattern;
        };
        struct Outgoing {
            Message parts;
            Clock::time_point deadline{};
        };
        struct ExecState {
            std::deque<ExecJob> queue;
            std::size_t queued_bytes = 0;
            std::future<std::string> future;
            std::string request_id;
            Outgoing reply;
        };
        struct Outbox {
            std::deque<Outgoing> parent;
            std::deque<Outgoing> children;
            std::size_t bytes = 0;
        };
        struct HeartbitState {
            int time = 0;
            std::string epoch;
            Clock::time_point next{};
        };

        int id_;
        int left_id_ = -1;
        int right_id_ = -1;
        zmq::context_t context_;
        zmq::socket_t parent_socket_;
        zmq::socket_t children_socket_;
        std::string parent_endpoint_;
        std::uint64_t config_version_ = 0;
        
        ExecState exec_;
        Outbox outbox_;
        HeartbitState heartbit_;

        void forwardFromChild();
        void handleFromParent();
        void handleAdmin(Message parts);
        void updateExec();
        void prepareExecReply(const std::string& type, const std::string& result);
        bool queueMessage(bool to_parent, Message& parts,
                          Clock::time_point deadline = Clock::now() + exec_timeout);
        void flushOutgoing();
        void sendHeartbit();

    public:
        Worker(int id, const std::string& parentEndpoint);
        void run(const std::string& generation);
};
