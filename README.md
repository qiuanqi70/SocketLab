# 实验6 SocketLab（Windows 版）

客户端与基于 Winsock2 的服务端，共享 `common/protocol.h` 的协议定义。
服务端只使用原生 Socket API：`socket / bind / listen / accept / send / recv /
shutdown / closesocket`，主线程 `accept`，每个客户端一个工作线程。

## 编译

在 “x64 Native Tools Command Prompt for VS 2019/2022” 中，仓库根目录执行：

```bat
cmake -S . -B build
cmake --build build --config Release
```

生成 `build\Release\client.exe` 与 `build\Release\server.exe`。

也可以直接用 cl 单独编译服务端：

```bat
cl /std:c++17 /EHsc /utf-8 /W4 /Fe:server\server.exe server\server.cpp /link ws2_32.lib
```

## 运行与联调

```bat
server.exe 5004        :: 不传参数时默认监听 5004
```

按 `Ctrl+C` 优雅退出。

跨机器联调：

1. 服务端机器首次运行时，Windows 防火墙会弹窗，勾选“专用网络”并允许访问；
   若已错过弹窗，请手动添加允许 TCP 5004 入站的规则。
2. 服务端机器执行 `ipconfig`，记下局域网 IPv4 地址。
3. 另一台电脑运行 `client.exe`，连接该 IP、端口 5004。
4. 同一台电脑测试则填 `127.0.0.1`。

## 文件说明

| 文件 | 说明 |
| --- | --- |
| `server/server.cpp` | 服务端（Windows / Winsock2） |
| `client/client.cpp` | 客户端（Windows / Winsock2） |
| `common/protocol.h` | 客户端/服务端共享的协议定义与编解码 |
| `common/protocol.md` | 协议说明 |
