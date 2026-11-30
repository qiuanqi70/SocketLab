#pragma once
// ============================================================================
// common/protocol.h
//   Lab6「基于 Socket 接口实现自定义协议通信」——客户端/服务端共享协议定义
//
// 本文件只依赖 C++17 标准库，不包含任何平台头文件，
// Windows 客户端与 Windows/Linux 服务端可以直接共用同一份代码。
//
// 设计要点（对应实验报告"操作方法与实验步骤"中要求说明的四点）：
//   1. 定界：固定 12 字节头部中的 Payload Length 给出 payload 字节数，
//      接收方按 "12 + Length" 切帧，因此 TCP 的粘包 / 半包都能正确处理。
//   2. 字段定界：所有整数显式按大端写入字节数组，禁止直接 memcpy 结构体
//      （结构体存在对齐填充，跨编译器/平台布局不一致）。
//   3. 透明传输：字符串按 UTF-8 原样写入，长度由头部给出，不依赖 '\0'
//      结束符，因此 payload 中可以携带任意字节内容。
//   4. 安全性：解析前先校验 Magic / Version / Length 上限，以及 Count 与
//      payload 长度是否自洽，避免越界读取与"长度字段说谎"。
// ============================================================================

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

namespace socketlab {

// ---------------------------------------------------------------------------
// 一、协议常量
// ---------------------------------------------------------------------------

constexpr uint16_t kMagic = 0xABCD;   // 魔数，用于识别合法报文
constexpr uint8_t kVersion = 0x01;    // 协议版本
constexpr size_t kHeaderSize = 12;    // 固定报文头长度（字节）
constexpr uint32_t kMaxPayload = 64u * 1024u;  // payload 上限 64 KiB

// 客户端请求的 Request ID 从 1 开始递增；服务端主动指示报文固定用 0。
constexpr uint32_t kIndicationRequestId = 0;

// 客户端列表项固定 10 字节：ID(4) + IPv4(4) + Port(2)
constexpr size_t kClientEntrySize = 10;
constexpr uint32_t kMaxListEntries =
    static_cast<uint32_t>((kMaxPayload - 4u) / kClientEntrySize);

// 单条聊天消息的应用层长度上限（SEND_REQ 除以外的 target_id 也要占 4 字节），
// 二者都必须与 payload 上限相容。
constexpr size_t kMaxMessageBytes = 4096;

// ---------------------------------------------------------------------------
// 二、报文类型
// ---------------------------------------------------------------------------

enum class MsgType : uint8_t {
    TimeReq = 0x01,   // 时间请求（payload 为空）
    NameReq = 0x02,   // 名称请求（payload 为空）
    ListReq = 0x03,   // 客户端列表请求（payload 为空）
    SendReq = 0x04,   // 消息转发请求：target_id(4) + message(UTF-8)

    TimeResp = 0x81,  // 时间响应：时间字符串
    NameResp = 0x82,  // 名称响应：主机名字符串
    ListResp = 0x83,  // 客户端列表响应：count(4) + count * (ID 4 + IPv4 4 + Port 2)
    SendResp = 0x84,  // 消息转发结果：status(4) + 描述字符串

    MessageInd = 0x90,  // 主动指示：服务端转发消息
    HelloInd = 0x91,    // 主动指示：欢迎消息，携带自身客户端编号

    ErrorResp = 0xFF,   // 错误响应：code(4) + 描述字符串
};

// 消息转发结果状态码（SEND_RESP.payload 前 4 字节）
enum class SendStatus : uint32_t {
    Ok = 0,              // 转发成功
    TargetNotFound = 1,  // 目标编号不存在
    TargetOffline = 2,   // 目标编号存在但连接已失效
    BadRequest = 3,      // 请求本身非法（如消息为空/超长）
};

// 错误响应码（ERROR_RESP.payload 前 4 字节）
enum class ErrorCode : uint32_t {
    UnknownType = 1,      // 不支持的报文类型
    BadPayload = 2,       // payload 长度或内容不合法
    PayloadTooLarge = 3,  // payload 超过 64 KiB
    Internal = 4,         // 服务端内部错误
};

// ---------------------------------------------------------------------------
// 三、基本数据结构
// ---------------------------------------------------------------------------

// 一条网络报文（未序列化）。type 用 uint8_t 保存原始值，
// 以便收到未知类型时仍能打印 / 记录，而不是直接触发未定义行为。
struct Packet {
    uint8_t type = 0;
    uint32_t request_id = 0;
    std::vector<uint8_t> payload;
};

// 已解析出的固定头部。
struct Header {
    uint8_t type = 0;
    uint32_t payload_length = 0;
    uint32_t request_id = 0;
};

enum class DecodeResult {
    NeedMore,  // 数据不足一个完整头部 / 完整 payload
    Ok,        // 头部合法
    Fatal,     // Magic / Version / 长度非法，连接不可继续
};

// 客户端列表项。ip 保存为主机序的 32 位数值（例如 10.0.0.5 -> 0x0A000005），
// 上线时按大端 4 字节写入，正好对应 "IPv4 (4B)" 字段。
struct ClientInfo {
    uint32_t id = 0;
    uint32_t ip = 0;
    uint16_t port = 0;
};

// ---------------------------------------------------------------------------
// 四、基础编解码（网络字节序 = 大端）
// ---------------------------------------------------------------------------

inline void put_u16(uint8_t* p, uint16_t v) {
    p[0] = static_cast<uint8_t>(v >> 8);
    p[1] = static_cast<uint8_t>(v & 0xFF);
}

inline void put_u32(uint8_t* p, uint32_t v) {
    p[0] = static_cast<uint8_t>((v >> 24) & 0xFF);
    p[1] = static_cast<uint8_t>((v >> 16) & 0xFF);
    p[2] = static_cast<uint8_t>((v >> 8) & 0xFF);
    p[3] = static_cast<uint8_t>(v & 0xFF);
}

inline uint16_t get_u16(const uint8_t* p) {
    return static_cast<uint16_t>((static_cast<uint16_t>(p[0]) << 8) | p[1]);
}

inline uint32_t get_u32(const uint8_t* p) {
    return (static_cast<uint32_t>(p[0]) << 24) | (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
}

inline void append_u16(std::vector<uint8_t>& out, uint16_t v) {
    out.push_back(static_cast<uint8_t>(v >> 8));
    out.push_back(static_cast<uint8_t>(v & 0xFF));
}

inline void append_u32(std::vector<uint8_t>& out, uint32_t v) {
    out.push_back(static_cast<uint8_t>((v >> 24) & 0xFF));
    out.push_back(static_cast<uint8_t>((v >> 16) & 0xFF));
    out.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
    out.push_back(static_cast<uint8_t>(v & 0xFF));
}

inline void append_string(std::vector<uint8_t>& out, const std::string& s) {
    out.insert(out.end(), s.begin(), s.end());
}

// ---------------------------------------------------------------------------
// 五、报文序列化 / 头部解析
// ---------------------------------------------------------------------------

// 把一个 Packet 序列化为 12 字节头部 + payload 的字节流。
inline std::vector<uint8_t> encode(const Packet& pkt) {
    std::vector<uint8_t> out(kHeaderSize + pkt.payload.size());
    put_u16(out.data(), kMagic);
    out[2] = kVersion;
    out[3] = pkt.type;
    put_u32(out.data() + 4, static_cast<uint32_t>(pkt.payload.size()));
    put_u32(out.data() + 8, pkt.request_id);
    if (!pkt.payload.empty()) {
        std::memcpy(out.data() + kHeaderSize, pkt.payload.data(), pkt.payload.size());
    }
    return out;
}

// 从接收缓冲区头部解析 12 字节头部。
// 调用方需保证 buf 至少可读 kHeaderSize 字节，或者返回 NeedMore。
inline DecodeResult decode_header(const uint8_t* buf, size_t size, Header& out) {
    if (size < kHeaderSize) {
        return DecodeResult::NeedMore;
    }
    if (get_u16(buf) != kMagic) {
        return DecodeResult::Fatal;  // 魔数不匹配：不是本协议的报文
    }
    if (buf[2] != kVersion) {
        return DecodeResult::Fatal;  // 版本不兼容
    }
    uint32_t len = get_u32(buf + 4);
    if (len > kMaxPayload) {
        return DecodeResult::Fatal;  // 长度字段不可信，拒绝并断开
    }
    out.type = buf[3];
    out.payload_length = len;
    out.request_id = get_u32(buf + 8);
    return DecodeResult::Ok;
}

// ---------------------------------------------------------------------------
// 六、请求 / 响应 / 指示的构造
// ---------------------------------------------------------------------------

inline Packet make_request(MsgType type, uint32_t request_id) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(type);
    pkt.request_id = request_id;
    return pkt;
}

inline Packet make_send_request(uint32_t request_id, uint32_t target_id,
                                const std::string& message) {
    Packet pkt = make_request(MsgType::SendReq, request_id);
    append_u32(pkt.payload, target_id);
    append_string(pkt.payload, message);
    return pkt;
}

inline Packet make_string_response(MsgType type, uint32_t request_id,
                                   const std::string& text) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(type);
    pkt.request_id = request_id;
    append_string(pkt.payload, text);
    return pkt;
}

inline Packet make_list_response(uint32_t request_id,
                                 const std::vector<ClientInfo>& clients) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(MsgType::ListResp);
    pkt.request_id = request_id;
    append_u32(pkt.payload, static_cast<uint32_t>(clients.size()));
    for (const auto& c : clients) {
        append_u32(pkt.payload, c.id);
        append_u32(pkt.payload, c.ip);  // 大端写入即 IPv4 网络序 4 字节
        append_u16(pkt.payload, c.port);
    }
    return pkt;
}

inline Packet make_send_response(uint32_t request_id, uint32_t status,
                                 const std::string& description) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(MsgType::SendResp);
    pkt.request_id = request_id;
    append_u32(pkt.payload, status);
    append_string(pkt.payload, description);
    return pkt;
}

inline Packet make_message_indication(uint32_t sender_id, uint32_t sender_ip,
                                      uint16_t sender_port, const std::string& message) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(MsgType::MessageInd);
    pkt.request_id = kIndicationRequestId;  // 主动指示固定为 0
    append_u32(pkt.payload, sender_id);
    append_u32(pkt.payload, sender_ip);
    append_u16(pkt.payload, sender_port);
    append_string(pkt.payload, message);
    return pkt;
}

inline Packet make_hello_indication(uint32_t self_id) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(MsgType::HelloInd);
    pkt.request_id = kIndicationRequestId;
    append_u32(pkt.payload, self_id);
    return pkt;
}

inline Packet make_error_response(uint32_t request_id, uint32_t code,
                                  const std::string& description) {
    Packet pkt;
    pkt.type = static_cast<uint8_t>(MsgType::ErrorResp);
    pkt.request_id = request_id;
    append_u32(pkt.payload, code);
    append_string(pkt.payload, description);
    return pkt;
}

// ---------------------------------------------------------------------------
// 七、payload 解析（长度必须严格校验）
// ---------------------------------------------------------------------------

inline bool decode_send_request(const std::vector<uint8_t>& payload, uint32_t& target_id,
                                std::string& message) {
    if (payload.size() < 4) {
        return false;
    }
    target_id = get_u32(payload.data());
    message.assign(payload.begin() + 4, payload.end());
    return true;
}

inline bool decode_list_response(const std::vector<uint8_t>& payload,
                                 std::vector<ClientInfo>& clients) {
    if (payload.size() < 4) {
        return false;
    }
    uint32_t count = get_u32(payload.data());
    if (count > kMaxListEntries) {
        return false;
    }
    if (payload.size() != 4 + static_cast<size_t>(count) * kClientEntrySize) {
        return false;  // 长度与 Count 不自洽
    }
    clients.clear();
    clients.reserve(count);
    const uint8_t* p = payload.data() + 4;
    for (uint32_t i = 0; i < count; ++i, p += kClientEntrySize) {
        ClientInfo info;
        info.id = get_u32(p);
        info.ip = get_u32(p + 4);
        info.port = get_u16(p + 8);
        clients.push_back(info);
    }
    return true;
}

inline bool decode_send_response(const std::vector<uint8_t>& payload, uint32_t& status,
                                 std::string& description) {
    if (payload.size() < 4) {
        return false;
    }
    status = get_u32(payload.data());
    description.assign(payload.begin() + 4, payload.end());
    return true;
}

inline bool decode_error_response(const std::vector<uint8_t>& payload, uint32_t& code,
                                  std::string& description) {
    if (payload.size() < 4) {
        return false;
    }
    code = get_u32(payload.data());
    description.assign(payload.begin() + 4, payload.end());
    return true;
}

inline bool decode_message_indication(const std::vector<uint8_t>& payload,
                                      uint32_t& sender_id, uint32_t& sender_ip,
                                      uint16_t& sender_port, std::string& message) {
    if (payload.size() < 10) {
        return false;
    }
    sender_id = get_u32(payload.data());
    sender_ip = get_u32(payload.data() + 4);
    sender_port = get_u16(payload.data() + 8);
    message.assign(payload.begin() + 10, payload.end());
    return true;
}

inline bool decode_hello_indication(const std::vector<uint8_t>& payload,
                                    uint32_t& self_id) {
    if (payload.size() < 4) {
        return false;
    }
    self_id = get_u32(payload.data());
    return true;
}

// ---------------------------------------------------------------------------
// 八、展示辅助
// ---------------------------------------------------------------------------

inline std::string payload_string(const std::vector<uint8_t>& payload) {
    return std::string(payload.begin(), payload.end());
}

inline std::string ipv4_to_string(uint32_t ip) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%u.%u.%u.%u", (ip >> 24) & 0xFF, (ip >> 16) & 0xFF,
                  (ip >> 8) & 0xFF, ip & 0xFF);
    return std::string(buf);
}

inline const char* type_name(uint8_t type) {
    switch (static_cast<MsgType>(type)) {
    case MsgType::TimeReq: return "TIME_REQ";
    case MsgType::NameReq: return "NAME_REQ";
    case MsgType::ListReq: return "LIST_REQ";
    case MsgType::SendReq: return "SEND_REQ";
    case MsgType::TimeResp: return "TIME_RESP";
    case MsgType::NameResp: return "NAME_RESP";
    case MsgType::ListResp: return "LIST_RESP";
    case MsgType::SendResp: return "SEND_RESP";
    case MsgType::MessageInd: return "MESSAGE_IND";
    case MsgType::HelloInd: return "HELLO_IND";
    case MsgType::ErrorResp: return "ERROR_RESP";
    }
    return "UNKNOWN";
}

inline std::string send_status_text(uint32_t status) {
    switch (static_cast<SendStatus>(status)) {
    case SendStatus::Ok: return "转发成功";
    case SendStatus::TargetNotFound: return "目标客户端编号不存在";
    case SendStatus::TargetOffline: return "目标客户端已离线";
    case SendStatus::BadRequest: return "请求内容非法";
    }
    return "未知状态";
}

inline std::string error_code_text(uint32_t code) {
    switch (static_cast<ErrorCode>(code)) {
    case ErrorCode::UnknownType: return "不支持的报文类型";
    case ErrorCode::BadPayload: return "payload 不合法";
    case ErrorCode::PayloadTooLarge: return "payload 超长";
    case ErrorCode::Internal: return "服务端内部错误";
    }
    return "未知错误";
}

}  // namespace socketlab
