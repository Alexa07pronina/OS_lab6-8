#include "controller.hpp"
#include "../common/signals.hpp"

#include <algorithm>
#include <cstring>
#include <iostream>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <unistd.h>
#include <utility>

void Controller::execNode(int id, std::string text, std::string pattern){
    auto error = [id](const std::string& message){
        std::cout << "Error:" << id << ": " << message << std::endl;
    };
    if (!topology_.contains(id)) { error("Not found"); return; }
    auto valid = [](const std::string& value){
        return std::all_of(value.begin(), value.end(), [](unsigned char ch){
            return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9');
        });
    };
    if (text.size() > max_text_size || pattern.size() > max_text_size ||
        !valid(text) || !valid(pattern)) { error("Expected [A-Za-z0-9], at most 100000000 bytes"); return; }
    if (exec_requests_.size() >= 128) { error("Too many pending requests"); return; }
    if (!pingNode(id)) { error("Node is unavailable"); return; }

    std::string request = std::to_string(next_request_id_++);
    exec_requests_.emplace(request, ExecRequest{id, Clock::now() + exec_timeout});

    Message parts = makeMessage({"EXEC", request, std::to_string(id)});
    addPart(parts, text);
    addPart(parts, pattern);
    if (!sendRequest(parts, topology_.getRootId())) execError(request, "Node is unavailable");
}

void Controller::startHeartbit(int time){
    if (time < 0) throw std::runtime_error("Heartbit time must be nonnegative milliseconds");
    heartbit_time_ = time;
    heartbit_epoch_ = std::to_string(next_request_id_++);
    for (const auto& [id, node] : topology_.getNodes()) {
        (void)node;
        heartbits_[id] = {Clock::now(), false};
        Message parts = makeMessage({"HEARTBIT", heartbit_epoch_, std::to_string(id), std::to_string(time)});
        sendRequest(parts, topology_.getRootId());
    }
}

bool Controller::readLine(std::string& line){
    std::size_t scanned = 0;
    while (!stop_requested) {
        pump(0);
        std::size_t end = input_buffer_.find('\n', scanned);
        if (end != std::string::npos) {
            line = input_buffer_.substr(0, end);
            input_buffer_.erase(0, end + 1);
            break;
        }
        if (input_buffer_.size() > max_text_size + 1) throw std::runtime_error("Input line is too long");
        scanned = input_buffer_.size();
        pollfd input = {STDIN_FILENO, POLLIN, 0};
        int ready = poll(&input, 1, 0);
        if (ready < 0) { 
            if (errno == EINTR) continue; 
            throw std::runtime_error(std::strerror(errno)); 
        }
        if (!(input.revents & (POLLIN | POLLHUP))) { pump(); continue; }
        char buffer[65536];
        ssize_t count = read(STDIN_FILENO, buffer, sizeof(buffer));
        if (count < 0) {
            if (errno == EINTR || errno == EAGAIN) continue;
            throw std::runtime_error(std::strerror(errno));
        }
        if (count == 0) {
            line = std::move(input_buffer_);
            input_buffer_.clear();
            if (line.empty()) return false;
            break;
        }
        input_buffer_.append(buffer, static_cast<std::size_t>(count));
    }
    if (stop_requested) return false;
    if (!line.empty() && line.back() == '\r') line.pop_back();
    if (line.size() > max_text_size) throw std::runtime_error("Input line is too long");
    return true;
}

void Controller::run(){
    std::string line;
    bool quit = false;
    while (readLine(line)) {
        std::istringstream input(line);
        std::string command, extra;
        if (!(input >> command)) continue;
        std::string error_prefix = "Error: ";
        try {
            if (command == "create" || command == "ping" || command == "remove" || command == "exec") {
                int id;
                if (!(input >> id)) throw std::runtime_error("Expected integer ID");
                if (command == "exec") error_prefix = "Error:" + std::to_string(id) + ": ";
                if (input >> extra) {
                    int parent;
                    std::istringstream value(extra);
                    char tail;
                    if (command != "create" || !(value >> parent) || (value >> tail) || (input >> extra))
                        throw std::runtime_error("Unexpected parameter");
                }
                if (command == "create") {
                    pid_t pid = createNode(id);
                    std::cout << "Ok: " << pid << std::endl;
                }
                else if (command == "ping") {
                    bool available = pingNode(id);
                    std::cout << "Ok: " << (available ? 1 : 0) << std::endl;
                }
                else if (command == "remove") { removeNode(id); std::cout << "Ok" << std::endl; }
                else {
                    std::string text, pattern;
                    if (!readLine(text) || !readLine(pattern)) {
                        std::cout << "Error:" << id << ": Incomplete EXEC input" << std::endl;
                        break;
                    }
                    execNode(id, std::move(text), std::move(pattern));
                }
            }
            else if (command == "heartbit") {
                int time;
                if (!(input >> time) || (input >> extra)) throw std::runtime_error("Expected heartbit time");
                startHeartbit(time);
                std::cout << "Ok" << std::endl;
            }
            else if (command == "exit" || command == "wait") {
                if (input >> extra) throw std::runtime_error("Unexpected parameter");
                if (command == "exit") { quit = true; break; }
                while (!exec_requests_.empty() && !stop_requested) pump();
                std::cout << "Ok" << std::endl;
            }
            else throw std::runtime_error("Unknown command");
        }
        catch (const std::exception& e) { std::cout << error_prefix << e.what() << std::endl; }
    }
    if (!quit && !stop_requested) while (!exec_requests_.empty() && !stop_requested) pump();
    while (!exec_requests_.empty()) execError(exec_requests_.begin()->first, "Cancelled by shutdown");
}
