#pragma once
#include <csignal>

inline volatile std::sig_atomic_t stop_requested = 0;

inline void requestStop(int) { stop_requested = 1; }

inline void installSignals(){
    struct sigaction action{};
    action.sa_handler = requestStop;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, nullptr);
    sigaction(SIGINT, &action, nullptr);
    action.sa_handler = SIG_IGN;
    sigaction(SIGPIPE, &action, nullptr);
}
