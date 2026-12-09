#include "worker.hpp"
#include "../common/signals.hpp"
#include <iostream>
#include <sys/prctl.h>
#include <unistd.h>

int main(int argc, char* argv[]){
    if (argc != 5) return 1;
    try {
        pid_t controller_pid = static_cast<pid_t>(std::stol(argv[4]));
        if (prctl(PR_SET_PDEATHSIG, SIGKILL) != 0) return 1;
        if (getppid() != controller_pid) return 1;
        installSignals();
        Worker worker(std::stoi(argv[1]), argv[2]);
        worker.run(argv[3]);
    }
    catch (const std::exception& e) {
        std::cerr << "Worker error: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
