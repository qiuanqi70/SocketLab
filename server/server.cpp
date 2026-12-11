// ============================================================================
// 实验6  基于 Socket 接口实现自定义协议通信 —— 服务端（Windows / Winsock2）
//
// 只使用原生 Socket API：socket / bind / listen / accept / send / recv /
// shutdown / closesocket。主线程 accept，每个客户端一个工作线程；
// 协议定义见 ../common/protocol.h（与客户端共用同一份）。
// ============================================================================

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "../common/protocol.h"

#pragma comment(lib, "ws2_32.lib")

using namespace socketlab;

// ============================== 全局状态 ==============================

struct Client {
    uint32_t id = 0;
    SOCKET sock = INVALID_SOCKET;
    sockaddr_in addr{};
    std::mutex send_mu;              // 保证同一连接上的报文不交错
};

static std::mutex g_gate;                                     // 保护在线客户端表
static std::map<uint32_t, std::shared_ptr<Client>> g_clients; // 编号 -> 客户端
static uint32_t g_next_id = 1;                                // 受 g_gate 保护
static std::vector<std::thread> g_threads;                    // 仅主线程访问
static std::mutex g_log_mu;
static std::atomic<bool> g_stop{false};

static BOOL WINAPI on_console_ctrl(DWORD type) {
    if (type == CTRL_C_EVENT || type == CTRL_BREAK_EVENT || type == CTRL_CLOSE_EVENT) {
        g_stop = true;   // 只置退出标志，收尾由主线程完成
        return TRUE;
    }
    return FALSE;
}

static void log_msg(const char* fmt, ...) {
    time_t now = time(nullptr);
    struct tm tmv{};
    localtime_s(&tmv, &now);
    char ts[16];
    strftime(ts, sizeof ts, "%H:%M:%S", &tmv);

    std::lock_guard<std::mutex> lk(g_log_mu);
    std::printf("[%s] ", ts);
    va_list ap;
    va_start(ap, fmt);
    std::vprintf(fmt, ap);
    va_end(ap);
    std::printf("\n");
    std::fflush(stdout);
}

static void print_wsa_error(const char* what) {
    std::fprintf(stderr, "%s 失败（Winsock 错误 %d）\n", what, ::WSAGetLastError());
}

// ============================== Socket 收发 ==============================

static bool recv_exact(SOCKET s, void* data, size_t len) {
    char* p = static_cast<char*>(data);
    while (len > 0) {
        int n = ::recv(s, p, static_cast<int>(len), 0);
        if (n <= 0) return false;    // 出错或对端关闭
        p += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

static bool send_all(SOCKET s, const void* data, size_t len) {
    const char* p = static_cast<const char*>(data);
    while (len > 0) {
        int n = ::send(s, p, static_cast<int>(len), 0);
        if (n <= 0) return false;
        p += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

static bool send_packet(Client& c, const Packet& pkt) {
    std::vector<uint8_t> bytes = encode(pkt);
    std::lock_guard<std::mutex> lk(c.send_mu);
    if (c.sock == INVALID_SOCKET) return false;
    return send_all(c.sock, bytes.data(), bytes.size());
}

static bool send_error(Client& c, uint32_t req, ErrorCode code, const std::string& desc) {
    return send_packet(c, make_error_response(req, static_cast<uint32_t>(code), desc));
}

static bool send_status(Client& c, uint32_t req, SendStatus status, const std::string& desc) {
    return send_packet(c, make_send_response(req, static_cast<uint32_t>(status), desc));
}

static bool reply_text(Client& c, const Packet& pkt, MsgType type, const std::string& text) {
    return send_packet(c, make_string_response(type, pkt.request_id, text));
}

// ============================== 请求处理 ==============================

static bool handle_send(Client& c, const Packet& pkt) {
    uint32_t target_id = 0;
    std::string message;
    if (!decode_send_request(pkt.payload, target_id, message))
        return send_status(c, pkt.request_id, SendStatus::BadRequest, "载荷不足 4 字节（缺少目标编号）");
    if (message.empty())
        return send_status(c, pkt.request_id, SendStatus::BadRequest, "消息内容不能为空");
    if (message.size() > kMaxMessageBytes)
        return send_status(c, pkt.request_id, SendStatus::BadRequest, "消息过长（上限 4096 字节）");

    // 复制 shared_ptr：即使目标在发送前断开，对象也保持有效
    std::shared_ptr<Client> target;
    {
        std::lock_guard<std::mutex> lk(g_gate);
        auto it = g_clients.find(target_id);
        if (it != g_clients.end()) target = it->second;
    }
    if (!target)
        return send_status(c, pkt.request_id, SendStatus::TargetNotFound, "目标客户端不存在");

    if (!send_packet(*target, make_message_indication(
                                  c.id, ntohl(c.addr.sin_addr.s_addr),
                                  ntohs(c.addr.sin_port), message)))
        return send_status(c, pkt.request_id, SendStatus::TargetOffline, "目标客户端已离线");

    log_msg("客户端 %u 转发 %zu 字节 -> %u", c.id, message.size(), target_id);
    return send_status(c, pkt.request_id, SendStatus::Ok,
                       "消息已送达客户端 " + std::to_string(target_id));
}

static bool handle_packet(Client& c, const Packet& pkt) {
    log_msg("客户端 %u 收到 %s（Request ID=%u）", c.id, type_name(pkt.type), pkt.request_id);

    switch (static_cast<MsgType>(pkt.type)) {
    case MsgType::TimeReq: {
        char buf[64];
        time_t now = time(nullptr);
        struct tm tmv{};
        if (localtime_s(&tmv, &now) != 0 ||
            strftime(buf, sizeof buf, "%Y-%m-%d %H:%M:%S", &tmv) == 0)
            return send_error(c, pkt.request_id, ErrorCode::Internal, "获取本地时间失败");
        return reply_text(c, pkt, MsgType::TimeResp, buf);
    }

    case MsgType::NameReq: {
        char host[256]{};
        if (gethostname(host, static_cast<int>(sizeof host)) != 0)
            return send_error(c, pkt.request_id, ErrorCode::Internal, "获取主机名失败");
        host[sizeof host - 1] = '\0';
        return reply_text(c, pkt, MsgType::NameResp, host);
    }

    case MsgType::ListReq: {
        std::vector<ClientInfo> clients;
        {
            std::lock_guard<std::mutex> lk(g_gate);
            clients.reserve(g_clients.size());
            for (const auto& item : g_clients) {
                const Client& cl = *item.second;
                clients.push_back(ClientInfo{cl.id, ntohl(cl.addr.sin_addr.s_addr),
                                             ntohs(cl.addr.sin_port)});
            }
        }
        return send_packet(c, make_list_response(pkt.request_id, clients));
    }

    case MsgType::SendReq:
        return handle_send(c, pkt);

    default:
        return send_error(c, pkt.request_id, ErrorCode::UnknownType, "未知的报文类型");
    }
}

// ============================== 客户端工作线程 ==============================

static void drop_client(const std::shared_ptr<Client>& c) {
    char ip[INET_ADDRSTRLEN]{};
    inet_ntop(AF_INET, &c->addr.sin_addr, ip, sizeof ip);

    {
        std::lock_guard<std::mutex> lk(g_gate);
        g_clients.erase(c->id);
    }
    {
        std::lock_guard<std::mutex> lk(c->send_mu);
        if (c->sock != INVALID_SOCKET) {
            ::closesocket(c->sock);
            c->sock = INVALID_SOCKET;
        }
    }
    log_msg("客户端 %u 下线：%s:%u", c->id, ip,
            static_cast<unsigned>(ntohs(c->addr.sin_port)));
}

static void worker(std::shared_ptr<Client> c) {
    if (!send_packet(*c, make_hello_indication(c->id))) {
        drop_client(c);
        return;
    }

    for (;;) {
        // TCP 是字节流：先读满 12 字节头，再按 Length 读满载荷（处理半包/粘包）
        uint8_t hdr[kHeaderSize];
        if (!recv_exact(c->sock, hdr, sizeof hdr)) break;

        Packet pkt;
        pkt.type = hdr[3];
        pkt.request_id = get_u32(hdr + 8);
        uint32_t len = get_u32(hdr + 4);

        if (get_u16(hdr) != kMagic || hdr[2] != kVersion) {
            log_msg("客户端 %u 报文头非法，断开连接", c->id);
            send_error(*c, pkt.request_id, ErrorCode::BadPayload, "非法的报文头（Magic/Version）");
            break;
        }
        if (len > kMaxPayload) {
            log_msg("客户端 %u Payload 超长，断开连接", c->id);
            send_error(*c, pkt.request_id, ErrorCode::PayloadTooLarge, "载荷超过 64 KiB 上限");
            break;
        }

        pkt.payload.resize(len);
        if (len > 0 && !recv_exact(c->sock, pkt.payload.data(), len)) break;

        if (!handle_packet(*c, pkt)) {
            log_msg("客户端 %u 发送响应失败，断开连接", c->id);
            break;
        }
    }

    drop_client(c);
}

// ============================== 主程序 ==============================

int main(int argc, char** argv) {
    unsigned port = 5004;
    if (argc > 2) {
        std::fprintf(stderr, "用法: %s [监听端口]\n", argv[0]);
        return 1;
    }
    if (argc == 2) {
        char* end = nullptr;
        unsigned long v = std::strtoul(argv[1], &end, 10);
        if (end == argv[1] || *end != '\0' || v == 0 || v > 65535) {
            std::fprintf(stderr, "端口非法: %s（应为 1~65535）\n", argv[1]);
            return 1;
        }
        port = static_cast<unsigned>(v);
    }

    ::SetConsoleOutputCP(CP_UTF8);   // 中文日志不乱码
    ::SetConsoleTitleW(L"SocketLab Server");

    WSADATA wsa{};
    if (::WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        std::fprintf(stderr, "WSAStartup 失败，无法初始化 Winsock\n");
        return 1;
    }
    ::SetConsoleCtrlHandler(on_console_ctrl, TRUE);

    SOCKET listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd == INVALID_SOCKET) {
        print_wsa_error("socket");
        ::WSACleanup();
        return 1;
    }
    // Windows 上 SO_REUSEADDR 会让第二个实例也能绑定同一端口（监听落在哪个
    // 进程不确定），因此服务端必须用 SO_EXCLUSIVEADDRUSE，重复绑定返回 10048。
    int one = 1;
    if (::setsockopt(listen_fd, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                     reinterpret_cast<const char*>(&one), static_cast<int>(sizeof one)) ==
        SOCKET_ERROR) {
        print_wsa_error("setsockopt(SO_EXCLUSIVEADDRUSE)");
        ::closesocket(listen_fd);
        ::WSACleanup();
        return 1;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr),
               static_cast<int>(sizeof addr)) == SOCKET_ERROR ||
        ::listen(listen_fd, SOMAXCONN) == SOCKET_ERROR) {
        print_wsa_error("bind/listen");
        ::closesocket(listen_fd);
        ::WSACleanup();
        return 1;
    }

    log_msg("==================================================");
    log_msg("实验6 服务端已启动，监听端口 %u（Winsock）", port);
    log_msg("等待客户端连接，按 Ctrl+C 优雅退出");
    log_msg("==================================================");

    while (!g_stop) {
        fd_set read_set;
        FD_ZERO(&read_set);
        FD_SET(listen_fd, &read_set);
        timeval tv{0, 200 * 1000};   // 200ms 超时，保证 Ctrl+C 后及时退出

        int r = ::select(0, &read_set, nullptr, nullptr, &tv);
        if (r == SOCKET_ERROR) {
            if (::WSAGetLastError() == WSAEINTR) continue;   // 被 Ctrl+C 打断，重新检查退出标志
            print_wsa_error("select");
            break;
        }
        if (r == 0) continue;

        sockaddr_in peer{};
        int peer_len = static_cast<int>(sizeof peer);
        SOCKET fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len);
        if (fd == INVALID_SOCKET) {
            log_msg("accept 失败（Winsock 错误 %d）", ::WSAGetLastError());
            continue;
        }

        auto c = std::make_shared<Client>();
        c->sock = fd;
        c->addr = peer;
        {
            std::lock_guard<std::mutex> lk(g_gate);
            c->id = g_next_id++;
            if (g_next_id == 0) g_next_id = 1;
            g_clients[c->id] = c;
        }

        char ip[INET_ADDRSTRLEN]{};
        inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof ip);
        log_msg("接受连接：%s:%u，客户端编号 %u",
                ip, static_cast<unsigned>(ntohs(peer.sin_port)), c->id);

        try {
            g_threads.emplace_back(worker, c);   // 退出时统一 join
        } catch (const std::exception& e) {
            log_msg("创建线程失败：%s", e.what());
            drop_client(c);
        }
    }

    log_msg("收到退出信号，正在关闭服务端…");
    ::closesocket(listen_fd);

    {
        std::lock_guard<std::mutex> lk(g_gate);
        for (auto& item : g_clients)
            ::shutdown(item.second->sock, SD_BOTH);   // 唤醒阻塞在 recv 的线程
    }
    for (auto& t : g_threads) t.join();

    ::WSACleanup();
    log_msg("所有客户端连接已关闭，服务端退出。");
    return 0;
}
