cmake_minimum_required(VERSION 3.20)
project(SocketLab LANGUAGES CXX)

# 客户端使用 Winsock（Windows）；服务端由队友负责，工程可自行添加。
if(NOT WIN32)
    message(FATAL_ERROR "客户端基于 Winsock，仅支持 Windows 构建")
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(client client/client.cpp)
target_include_directories(client PRIVATE common)
target_link_libraries(client PRIVATE ws2_32)

if(MSVC)
    target_compile_options(client PRIVATE /utf-8 /W4)
    # 静态链接 C 运行库，生成的 exe 不依赖 VC++ 运行库，便于直接提交/拷贝运行
    set_property(TARGET client PROPERTY MSVC_RUNTIME_LIBRARY
                 "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()
