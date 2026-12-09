# 实验6 服务端（Linux / WSL）

与 `client/` 配套的服务端，实现实验6要求的自定义应用层协议与并发处理。
只使用 C 语言形式的原生 Socket API（`socket/bind/listen/accept/send/recv/shutdown/close`），
不使用任何 Socket 封装类；协议编解码直接复用仓库的 `../common/protocol.h`。

## 文件说明

| 文件 | 说明 |
| --- | --- |
| `server.cpp` | 服务端源代码（C++17 + POSIX 线程） |
| `Makefile` | 编译脚本 |
| `test_client.py` | 协议级自动化测试脚本（模拟客户端） |
| `README.md` | 本文档 |

## 协议契约

协议以 `../common/protocol.md` 和 `../common/protocol.h` 为准，服务端直接包含该头文件，
两端使用同一份编解码实现，不存在协议定义不一致的问题：

- 固定 12 字节报文头：Magic `0xABCD`、Version `0x01`、Type、Payload Length、Request ID
- 所有多字节整数网络字节序（大端）；字符串 UTF-8、不依赖 `'\0'` 结尾
- `SEND_RESP`：Status(4B) + 描述；`ERROR_RESP`：Code(4B) + 描述
- 转发失败通过 `SEND_RESP` 返回：1 目标不存在 / 2 目标离线 / 3 请求非法
- 默认监听端口 **5004**（学号后四位），可通过命令行参数覆盖
- 单条聊天消息上限 **4096** 字节；Payload 上限 64 KiB

## 实现要点（简化后的结构）

- 主线程 `accept`，每个客户端一个 `std::thread`；线程句柄集中保存，Ctrl+C 时
  `shutdown` 所有连接并 `join` 全部线程后再退出；
- 在线表为 `map<uint32_t, shared_ptr<Client>>`：转发时复制一份 `shared_ptr`，
  即使目标在发送瞬间断开，对象生命周期也安全；
- 每个客户端一把发送锁，保证“转发消息”与“自身响应”不会在 socket 上交错；
- 接收采用「读满 12 字节头 → 按 Payload Length 读满载荷」，天然正确处理 TCP
  半包与粘包；
- 严格校验 Magic / Version / Payload Length，未知类型与非法载荷返回与客户端
  约定的错误报文；客户端断开由 `recv` 返回 0 感知并自动摘除。

## 编译与运行

```bash
make
./server 5004        # 不传参数时默认监听 5004
```

按 `Ctrl+C` 优雅退出（等待所有客户端线程结束）。

## 测试

### 1. 本机协议测试（WSL）

```bash
# 终端 1
make && ./server 5004

# 终端 2
python3 test_client.py 5004
```

覆盖：HELLO_IND、时间、名字、客户端列表、粘包/半包、双客户端互发消息、
未知类型、目标不存在、空消息、超长消息、客户端断开后的列表更新。

### 2. 与真实 Windows 客户端联调

1. 在 WSL 中启动服务端：`./server 5004`
2. 在 Windows 上运行客户端：直接使用仓库中的 `client/client.exe`，或在仓库根目录构建：

   ```bat
   cmake -S . -B build
   cmake --build build --config Release
   ```

3. 客户端菜单选择 `1) 连接服务器`，IP 填 `127.0.0.1`，端口 `5004`：
   - WSL2 默认支持从 Windows 通过 localhost 访问 WSL 中的服务；
   - 若连接失败：在 WSL 中执行 `hostname -I` 查看 WSL 的 IP，客户端改填该 IP；
     并检查 Windows 防火墙 / VPN / 代理是否拦截了 localhost 转发。
4. 打开两个客户端窗口，都连接后逐项验证：
   - `3) 获取时间`、`4) 获取名称`、`5) 获取列表`；
   - `6) 发送消息`，目标填对方编号，对方窗口实时显示
     `[消息] 来自客户端 #x (ip:port)：...`，发送方显示 `状态 0（转发成功）`；
   - `2) 断开连接` 后再次 `5) 获取列表`，确认断开的客户端已从列表消失。

演示多客户端并发时，同时打开 3 个以上客户端执行上述操作即可。

## 说明

- 服务端面向 Linux / WSL（g++，C++17）。Windows 下需改用 Winsock 接口，协议逻辑不变。
- `server` 为 Linux x86-64 可执行文件；重新编译执行 `make`，清理执行 `make clean`。
