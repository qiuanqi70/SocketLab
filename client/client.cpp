// ============================================================================
// client/client.cpp
//   Lab6「基于 Socket 接口实现自定义协议通信」——客户端（Windows，命令行界面）
//
//   功能：连接 / 断开 / 获取服务器时间 / 获取服务器名称 / 获取客户端列表 /
//         发送消息（经服务端转发）/ 退出，并实时显示服务端主动转发的消息。
//
//   结构：
//     * 主线程          —— 菜单、读用户输入、组包发送、等待响应
//     * 接收线程        —— recv() 循环 + 按 12 字节头部拆帧，响应按 RequestID
//                          投递给等待方，主动指示放入消息队列
//     * 呈现线程        —— 从消息队列取出指示报文并打印（不阻塞主线程）
//     * 输入线程        —— 收集 stdin 的整行输入，使主线程可被 Ctrl+C 及时唤醒
//
//   网络部分只使用原生 Winsock API（socket/connect/send/recv/closesocket），
//   未使用任何 Socket 封装类；协议定义见 ../common/protocol.h 与
//   ../common/protocol.md。
//
//   构建（"x64 Native Tools Command Prompt for VS 2019"，仓库根目录执行）：
//     cl /std:c++17 /EHsc /utf-8 /Foclient\client.obj client\client.cpp ^
//        /link ws2_32.lib /OUT:client\client.exe
// ============================================================================

#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../common/protocol.h"

#pragma comment(lib, "ws2_32.lib")

namespace {

using namespace socketlab;

// ---------------------------------------------------------------------------
// 0. 可调参数
// ---------------------------------------------------------------------------

constexpr const char* kDefaultServerIp = "127.0.0.1";
constexpr uint16_t kDefaultServerPort = 5004;  // 学号后四位，与服务端监听端口一致
constexpr int kConnectTimeoutMs = 5000;        // connect 超时
constexpr int kRequestTimeoutMs = 3000;        // 等待响应超时
constexpr DWORD kRecvPollMs = 500;             // recv 超时轮询间隔

// ---------------------------------------------------------------------------
// 1. 全局状态
// ---------------------------------------------------------------------------

std::atomic<bool> g_running{true};    // 进程是否继续运行（Ctrl+C / 菜单 0 置 false）
std::atomic<bool> g_connected{false}; // 当前是否存在有效连接
std::atomic<uint32_t> g_self_id{0};   // 服务端分配的自身客户端编号（HELLO_IND）

std::mutex g_conn_mtx;                // 保护 g_sock 的赋值/取用
SOCKET g_sock = INVALID_SOCKET;

std::mutex g_send_mtx;                // 串行化发送，避免两条报文在线路上交错

std::mutex g_pending_mtx;             // 保护 g_pending
std::unordered_map<uint32_t, std::shared_ptr<std::promise<Packet>>> g_pending;
std::atomic<uint32_t> g_next_request_id{1};

std::mutex g_ind_mtx;                 // 保护指示报文队列
std::condition_variable g_ind_cv;
std::deque<Packet> g_ind_queue;

std::mutex g_out_mtx;                 // 串行化控制台输出

std::mutex g_in_mtx;                  // 保护输入队列
std::condition_variable g_in_cv;
std::deque<std::string> g_in_queue;
bool g_in_eof = false;

std::thread g_recv_thread;
std::thread g_present_thread;
std::thread g_input_thread;

std::vector<ClientInfo> g_client_list;  // 最近一次 LIST_RESP 的结果（仅主线程访问）

// ---------------------------------------------------------------------------
// 2. 控制台输入输出辅助
// ---------------------------------------------------------------------------

void say(const std::string& text) {
    std::lock_guard<std::mutex> lk(g_out_mtx);
    std::cout << text << std::endl;
}

void prompt(const std::string& text) {
    std::lock_guard<std::mutex> lk(g_out_mtx);
    std::cout << text << std::flush;
}

std::string trim(const std::string& s) {
    size_t begin = 0;
    size_t end = s.size();
    while (begin < end && (s[begin] == ' ' || s[begin] == '\t' || s[begin] == '\r' ||
                           s[begin] == '\n')) {
        ++begin;
    }
    while (end > begin && (s[end - 1] == ' ' || s[end - 1] == '\t' || s[end - 1] == '\r' ||
                           s[end - 1] == '\n')) {
        --end;
    }
    return s.substr(begin, end - begin);
}

std::string pad(const std::string& s, size_t width) {
    std::string out = s;
    while (out.size() < width) {
        out.push_back(' ');
    }
    return out;
}

std::string hex_u8(uint8_t value) {
    char buf[8];
    std::snprintf(buf, sizeof(buf), "%02X", value);
    return std::string(buf);
}

bool parse_uint(const std::string& text, uint32_t& out) {
    std::string s = trim(text);
    if (s.empty()) {
        return false;
    }
    for (char c : s) {
        if (c < '0' || c > '9') {
            return false;
        }
    }
    try {
        unsigned long value = std::stoul(s);
        if (value == 0 || value > 0xFFFFFFFFul) {
            return false;
        }
        out = static_cast<uint32_t>(value);
        return true;
    } catch (...) {
        return false;
    }
}

// ---------------------------------------------------------------------------
// 3. 字符编码辅助（协议中字符串统一使用 UTF-8）
// ---------------------------------------------------------------------------

std::string utf16_to_utf8(const std::wstring& w) {
    if (w.empty()) {
        return std::string();
    }
    int n = ::WideCharToMultiByte(CP_UTF8, 0, w.c_str(), static_cast<int>(w.size()), nullptr, 0,
                                  nullptr, nullptr);
    if (n <= 0) {
        return std::string();
    }
    std::string out(static_cast<size_t>(n), '\0');
    ::WideCharToMultiByte(CP_UTF8, 0, w.c_str(), static_cast<int>(w.size()), &out[0], n, nullptr,
                          nullptr);
    return out;
}

// stdin 是否真的连着控制台（重定向/管道喂入时按 UTF-8 处理）
bool stdin_is_console() {
    HANDLE handle = ::GetStdHandle(STD_INPUT_HANDLE);
    DWORD mode = 0;
    return handle != INVALID_HANDLE_VALUE && ::GetConsoleMode(handle, &mode) != 0;
}

// 把控制台输入的原始字节转为 UTF-8：控制台使用当前代码页（中文系统为 936），
// 管道输入按 UTF-8 处理。这样中文消息不会在上线前就变成乱码。
std::string to_utf8(const std::string& raw) {
    if (raw.empty()) {
        return raw;
    }
    UINT cp = stdin_is_console() ? ::GetConsoleCP() : CP_UTF8;
    if (cp == CP_UTF8) {
        return raw;
    }
    int n = ::MultiByteToWideChar(cp, 0, raw.c_str(), static_cast<int>(raw.size()), nullptr, 0);
    if (n <= 0) {
        return raw;
    }
    std::wstring w(static_cast<size_t>(n), L'\0');
    ::MultiByteToWideChar(cp, 0, raw.c_str(), static_cast<int>(raw.size()), &w[0], n);
    return utf16_to_utf8(w);
}

std::string wsa_error_text(int code) {
    wchar_t* buffer = nullptr;
    DWORD n = ::FormatMessageW(FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM |
                                   FORMAT_MESSAGE_IGNORE_INSERTS,
                               nullptr, static_cast<DWORD>(code), 0,
                               reinterpret_cast<LPWSTR>(&buffer), 0, nullptr);
    std::string text =
        (n > 0 && buffer != nullptr) ? utf16_to_utf8(std::wstring(buffer, n))
                                     : ("错误码 " + std::to_string(code));
    if (buffer != nullptr) {
        ::LocalFree(buffer);
    }
    while (!text.empty() && (text.back() == '\r' || text.back() == '\n' || text.back() == ' ')) {
        text.pop_back();
    }
    return text;
}

// ---------------------------------------------------------------------------
// 4. 输入线程：把整行输入放进队列，主线程按需取出
//    这样主线程可以被 Ctrl+C / 连接断开等因素及时唤醒，而不是死等在 getline 上
// ---------------------------------------------------------------------------

void input_reader() {
    std::string line;
    while (std::getline(std::cin, line)) {
        {
            std::lock_guard<std::mutex> lk(g_in_mtx);
            g_in_queue.push_back(line);
        }
        g_in_cv.notify_one();
    }
    {
        std::lock_guard<std::mutex> lk(g_in_mtx);
        g_in_eof = true;
    }
    g_in_cv.notify_all();
}

// 取一行输入；返回 false 表示输入已结束（EOF）或程序正在退出
bool input_pop(std::string& out) {
    for (;;) {
        std::unique_lock<std::mutex> lk(g_in_mtx);
        if (!g_in_queue.empty()) {
            out = g_in_queue.front();
            g_in_queue.pop_front();
            return true;
        }
        if (g_in_eof || !g_running.load()) {
            return false;
        }
        g_in_cv.wait_for(lk, std::chrono::milliseconds(200));
    }
}

bool ask_line(const std::string& text, std::string& out) {
    prompt(text);
    return input_pop(out);
}

// ---------------------------------------------------------------------------
// 5. 拆帧：TCP 是字节流，需要按 "12 字节头部 + Payload Length" 切出完整报文
// ---------------------------------------------------------------------------

class Framer {
public:
    void append(const char* data, int size) {
        const uint8_t* begin = reinterpret_cast<const uint8_t*>(data);
        buf_.insert(buf_.end(), begin, begin + size);
    }

    // 1：取出一条完整报文（写入 out）
    // 0：数据不足，等待下一次 recv
    // -1：头部校验失败（Magic / Version / Length），连接不可继续
    int next(Packet& out) {
        const size_t avail = buf_.size() - off_;
        if (avail < kHeaderSize) {
            return 0;
        }
        Header header;
        DecodeResult result = decode_header(buf_.data() + off_, avail, header);
        if (result == DecodeResult::Fatal) {
            return -1;
        }
        if (result == DecodeResult::NeedMore) {
            return 0;
        }
        const size_t frame = kHeaderSize + header.payload_length;
        if (avail < frame) {
            return 0;  // 半包：payload 还没收全
        }
        out.type = header.type;
        out.request_id = header.request_id;
        out.payload.assign(buf_.begin() + off_ + kHeaderSize, buf_.begin() + off_ + frame);
        off_ += frame;
        if (off_ == buf_.size()) {
            buf_.clear();
            off_ = 0;
        } else if (off_ > 8192) {
            buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(off_));
            off_ = 0;
        }
        return 1;
    }

private:
    std::vector<uint8_t> buf_;
    size_t off_ = 0;
};

// ---------------------------------------------------------------------------
// 6. 发送
// ---------------------------------------------------------------------------

bool send_all(SOCKET sock, const uint8_t* data, size_t size) {
    size_t sent = 0;
    while (sent < size) {
        int n = ::send(sock, reinterpret_cast<const char*>(data + sent),
                       static_cast<int>(size - sent), 0);
        if (n == SOCKET_ERROR) {
            return false;
        }
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool send_packet(const Packet& packet) {
    std::vector<uint8_t> bytes = encode(packet);
    std::lock_guard<std::mutex> send_lock(g_send_mtx);
    SOCKET sock = INVALID_SOCKET;
    {
        std::lock_guard<std::mutex> lock(g_conn_mtx);
        sock = g_sock;
    }
    if (sock == INVALID_SOCKET) {
        return false;
    }
    return send_all(sock, bytes.data(), bytes.size());
}

// ---------------------------------------------------------------------------
// 7. 会话生命周期
// ---------------------------------------------------------------------------

// 让所有正在等待响应的请求立即失败（断开时使用，避免主线程死等）
void fail_all_pending(const std::string& reason) {
    std::unordered_map<uint32_t, std::shared_ptr<std::promise<Packet>>> pending;
    {
        std::lock_guard<std::mutex> lk(g_pending_mtx);
        pending.swap(g_pending);
    }
    std::exception_ptr error = std::make_exception_ptr(std::runtime_error(reason));
    for (auto& item : pending) {
        try {
            item.second->set_exception(error);
        } catch (...) {
            // 该 promise 可能已被设置，忽略
        }
    }
}

// 结束会话：关闭 socket、唤醒接收/呈现线程、唤醒等待响应的主线程。幂等。
void end_session(const std::string& reason) {
    if (!g_connected.exchange(false)) {
        return;  // 已经结束过了
    }
    SOCKET sock = INVALID_SOCKET;
    {
        std::lock_guard<std::mutex> lk(g_conn_mtx);
        sock = g_sock;
        g_sock = INVALID_SOCKET;
    }
    if (sock != INVALID_SOCKET) {
        ::shutdown(sock, SD_BOTH);
        ::closesocket(sock);
    }
    fail_all_pending(reason);
    g_ind_cv.notify_all();
    g_in_cv.notify_all();
}

void push_indication(Packet packet) {
    {
        std::lock_guard<std::mutex> lk(g_ind_mtx);
        g_ind_queue.push_back(std::move(packet));
    }
    g_ind_cv.notify_one();
}

// 打印一条主动指示报文
void show_indication(const Packet& packet) {
    if (packet.type == static_cast<uint8_t>(MsgType::MessageInd)) {
        uint32_t sender_id = 0;
        uint32_t sender_ip = 0;
        uint16_t sender_port = 0;
        std::string message;
        if (!decode_message_indication(packet.payload, sender_id, sender_ip, sender_port, message)) {
            say("[消息] 报文格式错误，已忽略");
            return;
        }
        say("[消息] 来自客户端 #" + std::to_string(sender_id) + " (" +
            ipv4_to_string(sender_ip) + ":" + std::to_string(sender_port) + ")：" + message);
    } else if (packet.type == static_cast<uint8_t>(MsgType::HelloInd)) {
        uint32_t self_id = 0;
        if (!decode_hello_indication(packet.payload, self_id)) {
            say("[系统] 收到格式错误的 HELLO_IND，已忽略");
            return;
        }
        g_self_id.store(self_id);
        say("[系统] 已连接，本客户端编号 #" + std::to_string(self_id));
    } else if (packet.type == static_cast<uint8_t>(MsgType::ErrorResp)) {
        uint32_t code = 0;
        std::string description;
        if (decode_error_response(packet.payload, code, description)) {
            say("[错误] " + std::to_string(code) + " " + error_code_text(code) +
                (description.empty() ? "" : "：" + description));
        } else {
            say("[错误] 收到格式错误的 ERROR_RESP");
        }
    } else {
        say("[系统] 收到未处理的主动报文 type=0x" + hex_u8(packet.type));
    }
}

// 呈现线程：串行打印指示报文，保证输出不与菜单文字交错
void present_loop() {
    for (;;) {
        Packet packet;
        {
            std::unique_lock<std::mutex> lk(g_ind_mtx);
            g_ind_cv.wait(lk, [] {
                return !g_ind_queue.empty() || !g_running.load() || !g_connected.load();
            });
            if (g_ind_queue.empty()) {
                return;  // 会话已结束且队列已清空
            }
            packet = std::move(g_ind_queue.front());
            g_ind_queue.pop_front();
        }
        show_indication(packet);
    }
}

// 分发一条完整报文：有 RequestID 的交给等待方，RequestID 为 0 的视为主动指示
void dispatch(Packet packet) {
    if (packet.request_id != kIndicationRequestId) {
        std::shared_ptr<std::promise<Packet>> waiter;
        {
            std::lock_guard<std::mutex> lk(g_pending_mtx);
            auto it = g_pending.find(packet.request_id);
            if (it != g_pending.end()) {
                waiter = it->second;
                g_pending.erase(it);
            }
        }
        if (waiter) {
            waiter->set_value(std::move(packet));
        } else {
            say("[警告] 收到无法匹配的响应（RequestID=" + std::to_string(packet.request_id) +
                "），可能是超时后才到达，已丢弃");
        }
        return;
    }
    push_indication(std::move(packet));
}

// 接收线程：recv -> 拆帧 -> 分发
void recv_loop(SOCKET sock) {
    Framer framer;
    char buffer[8192];
    while (g_running.load() && g_connected.load()) {
        int n = ::recv(sock, buffer, static_cast<int>(sizeof(buffer)), 0);
        if (n > 0) {
            framer.append(buffer, n);
            for (;;) {
                Packet packet;
                int result = framer.next(packet);
                if (result == 0) {
                    break;  // 需要更多字节
                }
                if (result < 0) {
                    say("[协议] 收到非法报文（Magic/Version/Length 校验失败），主动断开连接");
                    end_session("协议错误");
                    return;
                }
                dispatch(std::move(packet));
            }
        } else if (n == 0) {
            say("[连接] 服务端已关闭连接");
            end_session("服务端已断开连接");
            return;
        } else {
            int error = ::WSAGetLastError();
            if (error == WSAETIMEDOUT) {
                continue;  // SO_RCVTIMEO 轮询，用于检查退出标志
            }
            if (error == WSAEINTR) {
                continue;
            }
            if (!g_connected.load() || error == WSAENOTSOCK || error == WSAECONNRESET ||
                error == WSAECONNABORTED || error == WSAESHUTDOWN) {
                say("[连接] 连接中断：" + wsa_error_text(error));
            } else {
                say("[连接] 接收失败：" + wsa_error_text(error));
            }
            end_session("连接已中断");
            return;
        }
    }
    end_session("连接已关闭");
}

void join_session_threads() {
    if (g_recv_thread.joinable()) {
        g_recv_thread.join();
    }
    if (g_present_thread.joinable()) {
        g_present_thread.join();
    }
}

// ---------------------------------------------------------------------------
// 8. 请求 / 响应（按 RequestID 配对，带超时）
// ---------------------------------------------------------------------------

bool do_request(MsgType expected, Packet request, Packet& response, const std::string& what) {
    const uint32_t request_id = g_next_request_id.fetch_add(1);
    request.request_id = request_id;

    auto waiter = std::make_shared<std::promise<Packet>>();
    std::future<Packet> future = waiter->get_future();
    {
        std::lock_guard<std::mutex> lk(g_pending_mtx);
        g_pending[request_id] = waiter;
    }

    if (!send_packet(request)) {
        {
            std::lock_guard<std::mutex> lk(g_pending_mtx);
            g_pending.erase(request_id);
        }
        say("[发送] " + what + " 发送失败，连接可能已断开");
        return false;
    }

    if (future.wait_for(std::chrono::milliseconds(kRequestTimeoutMs)) !=
        std::future_status::ready) {
        {
            std::lock_guard<std::mutex> lk(g_pending_mtx);
            g_pending.erase(request_id);
        }
        say("[超时] " + what + " 在 " + std::to_string(kRequestTimeoutMs) + " ms 内未收到响应");
        return false;
    }

    try {
        response = future.get();
    } catch (const std::exception& e) {
        say(std::string("[连接] ") + e.what());
        return false;
    }

    if (response.type == static_cast<uint8_t>(MsgType::ErrorResp)) {
        uint32_t code = 0;
        std::string description;
        if (decode_error_response(response.payload, code, description)) {
            say("[错误] 服务端返回错误 " + std::to_string(code) + " " + error_code_text(code) +
                (description.empty() ? "" : "：" + description));
        } else {
            say("[错误] 服务端返回了格式错误的 ERROR_RESP");
        }
        return false;
    }

    if (response.type != static_cast<uint8_t>(expected)) {
        say("[协议] " + what + " 收到意外响应类型 " + std::string(type_name(response.type)));
        return false;
    }
    return true;
}

// ---------------------------------------------------------------------------
// 9. 具体功能
// ---------------------------------------------------------------------------

void print_client_list() {
    std::string text = "当前在线客户端：\n";
    text += "  " + pad("ID", 6) + pad("IP", 18) + "PORT\n";
    for (const auto& client : g_client_list) {
        text += "  " + pad("#" + std::to_string(client.id), 6) +
                pad(ipv4_to_string(client.ip), 18) + std::to_string(client.port) + "\n";
    }
    if (g_self_id.load() != 0) {
        text += "  （本客户端编号 #" + std::to_string(g_self_id.load()) + "）";
    }
    say(text);
}

void do_time() {
    Packet response;
    if (!do_request(MsgType::TimeResp, make_request(MsgType::TimeReq, 0), response, "获取服务器时间")) {
        return;
    }
    say("[时间] 服务端当前时间：" + payload_string(response.payload));
}

void do_name() {
    Packet response;
    if (!do_request(MsgType::NameResp, make_request(MsgType::NameReq, 0), response, "获取服务器名称")) {
        return;
    }
    say("[名称] 服务端主机名：" + payload_string(response.payload));
}

void do_list() {
    Packet response;
    if (!do_request(MsgType::ListResp, make_request(MsgType::ListReq, 0), response,
                     "获取客户端列表")) {
        return;
    }
    std::vector<ClientInfo> clients;
    if (!decode_list_response(response.payload, clients)) {
        say("[协议] LIST_RESP 的长度与 Count 不自洽，已丢弃");
        return;
    }
    g_client_list = clients;
    print_client_list();
}

void do_send() {
    if (g_client_list.empty()) {
        say("请先选择 5) 获取客户端列表，再发送消息。");
        return;
    }
    print_client_list();

    std::string id_text;
    if (!ask_line("目标客户端编号（例如 2）: ", id_text)) {
        return;
    }
    uint32_t target_id = 0;
    if (!parse_uint(id_text, target_id)) {
        say("编号必须是正整数");
        return;
    }
    bool found = false;
    for (const auto& client : g_client_list) {
        if (client.id == target_id) {
            found = true;
            break;
        }
    }
    if (!found) {
        say("编号 #" + std::to_string(target_id) + " 不在当前列表中");
        return;
    }

    std::string text;
    if (!ask_line("消息内容: ", text)) {
        return;
    }
    std::string message = to_utf8(text);
    if (message.empty()) {
        say("消息内容不能为空");
        return;
    }
    if (message.size() > kMaxMessageBytes) {
        say("消息过长（上限 " + std::to_string(kMaxMessageBytes) + " 字节）");
        return;
    }

    Packet response;
    if (!do_request(MsgType::SendResp, make_send_request(0, target_id, message), response,
                    "发送消息")) {
        return;
    }
    uint32_t status = 0;
    std::string description;
    if (!decode_send_response(response.payload, status, description)) {
        say("[协议] SEND_RESP 格式错误");
        return;
    }
    std::string info = "状态 " + std::to_string(status) + "（" + send_status_text(status) + "）";
    if (!description.empty()) {
        info += "：" + description;
    }
    say("[发送] " + info);
}

// ---------------------------------------------------------------------------
// 10. 连接 / 断开 / 菜单
// ---------------------------------------------------------------------------

void do_connect() {
    std::string ip_text;
    if (!ask_line(std::string("服务器 IP [") + kDefaultServerIp + "]: ", ip_text)) {
        return;
    }
    ip_text = trim(ip_text);
    if (ip_text.empty()) {
        ip_text = kDefaultServerIp;
    }

    std::string port_text;
    if (!ask_line("服务器端口 [" + std::to_string(kDefaultServerPort) + "]: ", port_text)) {
        return;
    }
    uint32_t port = kDefaultServerPort;
    if (!trim(port_text).empty()) {
        if (!parse_uint(trim(port_text), port) || port > 65535) {
            say("端口号非法（应为 1-65535）");
            return;
        }
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<u_short>(port));
    if (::inet_pton(AF_INET, ip_text.c_str(), &address.sin_addr) != 1) {
        say("IP 地址格式非法：" + ip_text);
        return;
    }

    SOCKET sock = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (sock == INVALID_SOCKET) {
        say("[连接] 创建 socket 失败：" + wsa_error_text(::WSAGetLastError()));
        return;
    }

    // 非阻塞 connect + select 实现连接超时，避免默认约 21 秒的等待
    u_long nonblocking = 1;
    ::ioctlsocket(sock, FIONBIO, &nonblocking);
    int rc = ::connect(sock, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    if (rc == SOCKET_ERROR) {
        int error = ::WSAGetLastError();
        if (error != WSAEWOULDBLOCK && error != WSAEINPROGRESS) {
            say("[连接] 连接失败：" + wsa_error_text(error));
            ::closesocket(sock);
            return;
        }
        fd_set write_set;
        fd_set error_set;
        FD_ZERO(&write_set);
        FD_ZERO(&error_set);
        FD_SET(sock, &write_set);
        FD_SET(sock, &error_set);
        timeval timeout{};
        timeout.tv_sec = kConnectTimeoutMs / 1000;
        timeout.tv_usec = (kConnectTimeoutMs % 1000) * 1000;
        int selected = ::select(0, nullptr, &write_set, &error_set, &timeout);
        if (selected == 0) {
            say("[连接] 连接超时（" + std::to_string(kConnectTimeoutMs) + " ms）");
            ::closesocket(sock);
            return;
        }
        if (selected == SOCKET_ERROR || !FD_ISSET(sock, &write_set)) {
            say("[连接] 连接失败：" + wsa_error_text(::WSAGetLastError()));
            ::closesocket(sock);
            return;
        }
        int so_error = 0;
        int so_error_len = sizeof(so_error);
        ::getsockopt(sock, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&so_error), &so_error_len);
        if (so_error != 0) {
            say("[连接] 连接失败：" + wsa_error_text(so_error));
            ::closesocket(sock);
            return;
        }
    }
    nonblocking = 0;
    ::ioctlsocket(sock, FIONBIO, &nonblocking);

    // recv 带 500 ms 超时：既能及时响应退出标志，又不必在多线程里 closesocket
    DWORD recv_timeout = kRecvPollMs;
    ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&recv_timeout),
                 sizeof(recv_timeout));
    int enable = 1;
    ::setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&enable),
                 sizeof(enable));

    // 上一会话残留的线程（对端已断开但主线程还没回收）先回收
    join_session_threads();

    {
        std::lock_guard<std::mutex> lk(g_conn_mtx);
        g_sock = sock;
    }
    g_self_id.store(0);
    g_client_list.clear();
    {
        std::lock_guard<std::mutex> lk(g_ind_mtx);
        g_ind_queue.clear();
    }
    g_next_request_id.store(1);  // 新会话的 Request ID 从 1 重新开始
    g_connected.store(true);

    g_recv_thread = std::thread(recv_loop, sock);
    g_present_thread = std::thread(present_loop);

    say("[连接] 已连接到 " + ip_text + ":" + std::to_string(port));
}

void do_disconnect() {
    if (!g_connected.load()) {
        say("[连接] 当前未连接");
        return;
    }
    end_session("客户端主动断开连接");
    join_session_threads();
    g_client_list.clear();
    g_self_id.store(0);
    say("[连接] 已断开与服务端的连接");
}

void print_menu(bool connected) {
    std::string text = "\n================ SocketLab 客户端 ================\n";
    if (connected) {
        text += " 状态：已连接";
        if (g_self_id.load() != 0) {
            text += "（本客户端编号 #" + std::to_string(g_self_id.load()) + "）";
        }
        text += "\n";
    } else {
        text += " 状态：未连接\n";
    }
    text += "  1) 连接服务器\n";
    text += "  2) 断开连接\n";
    text += "  3) 获取服务器时间\n";
    text += "  4) 获取服务器名称\n";
    text += "  5) 获取客户端列表\n";
    text += "  6) 发送消息\n";
    text += "  0) 退出\n";
    text += "=================================================\n";
    text += "请选择: ";
    prompt(text);
}

void menu_loop() {
    for (;;) {
        if (!g_running.load()) {
            break;
        }
        print_menu(g_connected.load());

        std::string line;
        if (!input_pop(line)) {
            break;  // 输入结束或程序退出
        }
        std::string choice = trim(line);
        if (choice.empty()) {
            continue;
        }

        if (choice == "0") {
            break;
        } else if (choice == "1") {
            if (g_connected.load()) {
                say("已经连接到服务端，如需切换请先选择 2) 断开连接");
            } else {
                do_connect();
            }
        } else if (choice == "2") {
            if (g_connected.load()) {
                do_disconnect();
            } else {
                say("尚未连接服务端");
            }
        } else if (choice == "3" || choice == "4" || choice == "5" || choice == "6") {
            if (!g_connected.load()) {
                say("尚未连接服务端，请先选择 1) 连接服务器");
                continue;
            }
            if (choice == "3") {
                do_time();
            } else if (choice == "4") {
                do_name();
            } else if (choice == "5") {
                do_list();
            } else {
                do_send();
            }
        } else {
            say("无效选项：" + choice);
        }
    }
}

// ---------------------------------------------------------------------------
// 11. 退出
// ---------------------------------------------------------------------------

BOOL WINAPI on_console_ctrl(DWORD type) {
    if (type == CTRL_C_EVENT || type == CTRL_BREAK_EVENT || type == CTRL_CLOSE_EVENT) {
        g_running.store(false);
        g_in_cv.notify_all();
        g_ind_cv.notify_all();
        return TRUE;  // 由主线程完成关闭 socket / join 线程等收尾工作
    }
    return FALSE;
}

void shutdown_all() {
    g_running.store(false);
    g_in_cv.notify_all();
    g_ind_cv.notify_all();
    end_session("程序退出");
    join_session_threads();
    if (g_input_thread.joinable()) {
        g_input_thread.detach();  // 输入线程可能仍阻塞在 getline，进程退出时自然结束
    }
    ::WSACleanup();
}

}  // namespace

int main() {
    ::SetConsoleOutputCP(CP_UTF8);
    ::SetConsoleTitleW(L"SocketLab Client");

    WSADATA wsa{};
    if (::WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        std::cout << "WSAStartup 失败，无法初始化 Winsock" << std::endl;
        return 1;
    }
    ::SetConsoleCtrlHandler(on_console_ctrl, TRUE);
    g_input_thread = std::thread(input_reader);

    say("SocketLab 客户端已启动（协议 v1.0，默认端口 " +
        std::to_string(kDefaultServerPort) + "）");
    menu_loop();
    shutdown_all();
    say("客户端已退出");
    return 0;
}
