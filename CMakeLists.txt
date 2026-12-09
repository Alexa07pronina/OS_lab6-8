cmake_minimum_required(VERSION 3.16)

project(lab6_8 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "Controller/Worker require Linux. Use Linux or WSL.")
endif()

find_package(cppzmq REQUIRED)
find_package(Threads REQUIRED)

add_executable(controller
    src/controller/main.cpp
    src/controller/controller.cpp
    src/controller/commands.cpp
    src/controller/processes.cpp
    src/controller/topology.cpp
)

add_executable(worker
    src/worker/main.cpp
    src/worker/worker.cpp
)
target_link_libraries(controller PRIVATE cppzmq)
target_link_libraries(worker PRIVATE cppzmq)
target_link_libraries(worker PRIVATE Threads::Threads)
target_link_libraries(controller PRIVATE Threads::Threads)
target_compile_options(controller PRIVATE -Wall -Wextra -Wpedantic)
target_compile_options(worker PRIVATE -Wall -Wextra -Wpedantic)
add_dependencies(controller worker)

