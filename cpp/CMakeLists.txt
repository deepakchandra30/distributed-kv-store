cmake_minimum_required(VERSION 3.16)
project(dkv_cpp CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)

find_package(Threads REQUIRED)

add_library(dkv
  src/ring.cpp
  src/client.cpp)
target_include_directories(dkv PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dkv PUBLIC Threads::Threads)

add_executable(dkvctl src/dkvctl.cpp)
target_link_libraries(dkvctl PRIVATE dkv)

add_executable(dkvbench src/dkvbench.cpp)
target_link_libraries(dkvbench PRIVATE dkv)

add_executable(dkv_ringdump src/ringdump.cpp)
target_link_libraries(dkv_ringdump PRIVATE dkv)

enable_testing()
add_executable(dkv_tests
  tests/main.cpp
  tests/test_codec.cpp
  tests/test_ring.cpp
  tests/test_client.cpp)
target_include_directories(dkv_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
target_link_libraries(dkv_tests PRIVATE dkv)
add_test(NAME dkv_cpp_tests COMMAND dkv_tests)
