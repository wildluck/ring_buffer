cmake_minimum_required(VERSION 3.16)
project(ring_buffer CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(ring_buffer_test main.cpp)

target_include_directories(ring_buffer_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

target_compile_options(ring_buffer_test PRIVATE
    -O2
    -Wall
    -Wextra
    -Wpedantic
)

find_package(Threads REQUIRED)
target_link_libraries(ring_buffer_test PRIVATE Threads::Threads)