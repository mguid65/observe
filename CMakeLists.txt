cmake_minimum_required(VERSION 4.0)
project(observe)

set(CMAKE_CXX_STANDARD 20)

set(OBSERVE_INCLUDE include)

add_library(observe INTERFACE)
target_include_directories(observe INTERFACE ${OBSERVE_INCLUDE})

add_executable(main example/http_sim.cpp
        include/observe/common.hpp)
target_link_libraries(main PRIVATE observe)