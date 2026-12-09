#include "controller.hpp"
#include "../common/signals.hpp"
#include <iostream>
#include <exception>
#include <filesystem>
#include <stdexcept>

int main(int argc, char* argv[]){
    try {
        installSignals();
        if (argc > 2) throw std::runtime_error("Usage: controller [path_to_worker]");
        auto worker = argc == 2
            ? std::filesystem::absolute(argv[1])
            : std::filesystem::read_symlink("/proc/self/exe").parent_path() / "worker";
        Controller controller(worker.string());
        controller.run();
    }
    catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
