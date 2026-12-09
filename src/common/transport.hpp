#pragma once

#include <zmq_addon.hpp>
#include <chrono>
#include <cerrno>
#include <cstddef>
#include <iterator>
#include <initializer_list>
#include <string>
#include <vector>

using Message = std::vector<zmq::message_t>;
using Clock = std::chrono::steady_clock;

inline void addPart(Message& parts, const std::string& value){
    parts.emplace_back(value.data(), value.size());
}

inline Message makeMessage(std::initializer_list<std::string> values){
    Message parts;
    parts.reserve(values.size());
    for (const auto& value : values) addPart(parts, value);
    return parts;
}

inline std::size_t messageSize(const Message& parts){
    std::size_t size = 0;
    for (const auto& part : parts) size += part.size();
    return size;
}

inline void configureSocket(zmq::socket_t& socket, bool router){
    socket.set(zmq::sockopt::linger, 0);
    socket.set(zmq::sockopt::sndhwm, 8);
    socket.set(zmq::sockopt::rcvhwm, 8);
    if (router) {
        socket.set(zmq::sockopt::router_mandatory, 1);
        socket.set(zmq::sockopt::router_handover, 1);
    }
    else socket.set(zmq::sockopt::immediate, 1);
}

inline bool trySend(zmq::socket_t& socket, Message& parts){
    Message copy(parts.size());
    for (std::size_t i = 0; i < parts.size(); i++) copy[i].copy(parts[i]);
    try {
        return zmq::send_multipart(socket, copy, zmq::send_flags::dontwait).has_value();
    }
    catch (const zmq::error_t& e) {
        if (e.num() == EAGAIN || e.num() == EHOSTUNREACH || e.num() == EINTR) return false;
        throw;
    }
}

inline bool receive(zmq::socket_t& socket, Message& parts){
    try {
        return zmq::recv_multipart(socket, std::back_inserter(parts),
                                   zmq::recv_flags::dontwait).has_value();
    }
    catch (const zmq::error_t& e) { if (e.num() == EINTR) return false; throw; }
}

inline void addRoute(Message& parts, int id){
    std::string route = std::to_string(id);
    parts.insert(parts.begin(), zmq::message_t(route.data(), route.size()));
}

constexpr std::size_t max_text_size = 100000000;
constexpr std::size_t max_queue_bytes = 256ULL * 1024 * 1024;
constexpr std::size_t max_outbox_bytes = 1024ULL * 1024 * 1024;
constexpr auto request_timeout = std::chrono::seconds(2);
constexpr auto exec_timeout = std::chrono::minutes(5);
