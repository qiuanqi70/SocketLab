#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""实验6 服务端功能测试脚本（严格按 SocketLab/common/protocol.md 模拟客户端）。

用法：
    终端 1（WSL/Linux）：make && ./server 5004
    终端 2            ：python3 test_client.py 5004
"""

import re
import socket
import struct
import sys
import time

MAGIC = 0xABCD
VERSION = 0x01

TIME_REQ, NAME_REQ, LIST_REQ, SEND_REQ = 0x01, 0x02, 0x03, 0x04
TIME_RESP, NAME_RESP, LIST_RESP, SEND_RESP = 0x81, 0x82, 0x83, 0x84
MESSAGE_IND, HELLO_IND, ERROR_RESP = 0x90, 0x91, 0xFF

SEND_OK = 0
SEND_TARGET_NOT_FOUND = 1
SEND_TARGET_OFFLINE = 2
SEND_BAD_REQUEST = 3

ERR_UNKNOWN_TYPE = 1
ERR_BAD_PAYLOAD = 2
ERR_PAYLOAD_TOO_LARGE = 3
ERR_INTERNAL = 4

MAX_MESSAGE_BYTES = 4096

HDR = struct.Struct("!HBBII")  # 12 Bytes: Magic, Version, Type, Length, RequestID
HOST = "127.0.0.1"

PASSED = 0
FAILED = 0


def check(name, ok, detail=""):
    global PASSED, FAILED
    if ok:
        PASSED += 1
        print(f"  [PASS] {name}")
    else:
        FAILED += 1
        print(f"  [FAIL] {name}" + (f"  =>  {detail}" if detail else ""))


def frame_bytes(msg_type, req_id, payload=b""):
    return HDR.pack(MAGIC, VERSION, msg_type, len(payload), req_id) + payload


def parse_u32_string(payload):
    """解析 '状态/错误码(4B) + UTF-8 描述'；格式错误返回 None。"""
    if len(payload) < 4:
        return None
    (code,) = struct.unpack("!I", payload[:4])
    return code, payload[4:].decode("utf-8", "replace")


def parse_list(payload):
    """解析 LIST_RESP，返回 [(id, ip, port), ...]；格式错误返回 None。"""
    if len(payload) < 4:
        return None
    (count,) = struct.unpack("!I", payload[:4])
    if len(payload) != 4 + count * 10:
        return None
    entries = []
    off = 4
    for _ in range(count):
        cid, ip, port = struct.unpack("!I4sH", payload[off:off + 10])
        entries.append((cid, socket.inet_ntoa(ip), port))
        off += 10
    return entries


class TestClient:
    def __init__(self, host, port, name):
        self.name = name
        self.sock = socket.create_connection((host, port), timeout=5.0)
        self.sock.settimeout(5.0)
        self.local_ip, self.local_port = self.sock.getsockname()
        self._req = 0

    def next_req_id(self):
        self._req += 1
        return self._req

    def send(self, msg_type, req_id, payload=b""):
        self.sock.sendall(frame_bytes(msg_type, req_id, payload))

    def send_raw(self, data):
        self.sock.sendall(data)

    def _recv_exact(self, n):
        data = b""
        while len(data) < n:
            chunk = self.sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError(f"{self.name}: 服务端关闭了连接")
            data += chunk
        return data

    def recv(self):
        magic, version, msg_type, length, req_id = HDR.unpack(self._recv_exact(HDR.size))
        if magic != MAGIC or version != VERSION:
            raise ValueError(
                f"{self.name}: 非法报文头 magic=0x{magic:04X} version=0x{version:02X}")
        payload = self._recv_exact(length) if length else b""
        return msg_type, req_id, payload

    def expect(self, want_type):
        while True:
            msg_type, req_id, payload = self.recv()
            if msg_type == want_type:
                return req_id, payload
            print(f"    [{self.name}] 跳过非期望报文 type=0x{msg_type:02X}")

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def run_tests(host, port):
    global FAILED
    a = None
    b = None

    try:
        print("\n[1] 建立连接 / HELLO_IND")
        a = TestClient(host, port, "A")
        rid, payload = a.expect(HELLO_IND)
        check("连接后首先收到 HELLO_IND", True)
        check("HELLO_IND 的 Request ID 为 0", rid == 0, f"rid={rid}")
        check("HELLO_IND 载荷为 4 字节", len(payload) == 4, f"len={len(payload)}")
        id_a = struct.unpack("!I", payload)[0] if len(payload) == 4 else -1
        check("分配到的客户端编号为正整数", id_a > 0, f"id={id_a}")

        b = TestClient(host, port, "B")
        _, payload = b.expect(HELLO_IND)
        id_b = struct.unpack("!I", payload)[0] if len(payload) == 4 else -1
        check("客户端编号按连接顺序递增", id_b == id_a + 1, f"id_a={id_a} id_b={id_b}")

        print("\n[2] 获取时间 TIME_REQ / TIME_RESP")
        req = a.next_req_id()
        a.send(TIME_REQ, req)
        rid, payload = a.expect(TIME_RESP)
        text = payload.decode("utf-8", "replace")
        check("TIME_RESP 的 Request ID 与请求一致", rid == req, f"rid={rid} req={req}")
        check("TIME_RESP 为合法时间字符串",
              re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", text) is not None, repr(text))

        print("\n[3] 获取名字 NAME_REQ / NAME_RESP")
        req = a.next_req_id()
        a.send(NAME_REQ, req)
        rid, payload = a.expect(NAME_RESP)
        check("NAME_RESP 的 Request ID 一致", rid == req)
        check("NAME_RESP 主机名非空", len(payload) > 0, repr(payload))

        print("\n[4] 客户端列表 LIST_REQ / LIST_RESP")
        req = a.next_req_id()
        a.send(LIST_REQ, req)
        rid, payload = a.expect(LIST_RESP)
        entries = parse_list(payload) if rid == req else None
        check("LIST_RESP 的 Request ID 一致", rid == req, f"rid={rid}")
        check("LIST_RESP 可以完整解析", entries is not None, payload.hex())
        if entries:
            check("列表数量为 2", len(entries) == 2, str(entries))
            by_id = {e[0]: e for e in entries}
            check("列表中 A(id=1) 的 IP/端口正确",
                  by_id.get(id_a) == (id_a, a.local_ip, a.local_port), str(by_id.get(id_a)))
            check("列表中 B(id=2) 的 IP/端口正确",
                  by_id.get(id_b) == (id_b, b.local_ip, b.local_port), str(by_id.get(id_b)))

        print("\n[5] 字节流处理：粘包与分片")
        req1 = a.next_req_id()
        req2 = a.next_req_id()
        a.send_raw(frame_bytes(TIME_REQ, req1) + frame_bytes(NAME_REQ, req2))
        rid_t, _ = a.expect(TIME_RESP)
        rid_n, _ = a.expect(NAME_RESP)
        check("一次 send 携带两帧时服务端能正确拆包",
              rid_t == req1 and rid_n == req2, f"rid_t={rid_t} rid_n={rid_n}")

        req = a.next_req_id()
        frame = frame_bytes(TIME_REQ, req)
        for i in range(0, len(frame), 5):
            a.send_raw(frame[i:i + 5])
            time.sleep(0.02)
        rid, _ = a.expect(TIME_RESP)
        check("一帧拆成多个 TCP 分片时服务端能正确重组", rid == req, f"rid={rid}")

        print("\n[6] 消息转发 SEND_REQ / MESSAGE_IND / SEND_RESP")
        message = "你好，客户端 B！这是一条转发消息。".encode("utf-8")
        req = a.next_req_id()
        a.send(SEND_REQ, req, struct.pack("!I", id_b) + message)

        rid_ind, ind = b.expect(MESSAGE_IND)
        check("B 收到 MESSAGE_IND", True)
        check("MESSAGE_IND 的 Request ID 为 0", rid_ind == 0, f"rid={rid_ind}")
        check("MESSAGE_IND 载荷长度合法", len(ind) >= 10, f"len={len(ind)}")
        if len(ind) >= 10:
            sender_id, sender_ip, sender_port = struct.unpack("!I4sH", ind[:10])
            check("MESSAGE_IND 发送者编号正确", sender_id == id_a, f"sender={sender_id}")
            check("MESSAGE_IND 发送者 IP 正确",
                  socket.inet_ntoa(sender_ip) == a.local_ip, socket.inet_ntoa(sender_ip))
            check("MESSAGE_IND 发送者端口正确",
                  sender_port == a.local_port, f"port={sender_port} expect={a.local_port}")
            check("MESSAGE_IND 消息内容与原文一致", ind[10:] == message)

        rid_resp, resp = a.expect(SEND_RESP)
        status = parse_u32_string(resp)
        check("A 收到 SEND_RESP 且 Request ID 一致", rid_resp == req, f"rid={rid_resp}")
        check("SEND_RESP 状态码为 0（成功）",
              status is not None and status[0] == SEND_OK, repr(status))

        print("\n[7] 异常处理")
        req = a.next_req_id()
        a.send(SEND_REQ, req, struct.pack("!I", 999999) + b"hello")
        rid, payload = a.expect(SEND_RESP)
        status = parse_u32_string(payload)
        check("转发给不存在的编号返回 SEND_RESP 状态 1",
              rid == req and status is not None and status[0] == SEND_TARGET_NOT_FOUND,
              f"rid={rid} resp={status}")

        req = a.next_req_id()
        a.send(0x7F, req, b"")
        rid, payload = a.expect(ERROR_RESP)
        code = parse_u32_string(payload)
        check("未知报文类型返回 ERROR_RESP 错误码 1",
              rid == req and code is not None and code[0] == ERR_UNKNOWN_TYPE,
              f"rid={rid} resp={code}")

        req = a.next_req_id()
        a.send(SEND_REQ, req, b"\x00")
        rid, payload = a.expect(SEND_RESP)
        status = parse_u32_string(payload)
        check("SEND_REQ 不足 4 字节返回 SEND_RESP 状态 3",
              rid == req and status is not None and status[0] == SEND_BAD_REQUEST,
              f"rid={rid} resp={status}")

        req = a.next_req_id()
        a.send(SEND_REQ, req, struct.pack("!I", id_b) + b"")
        rid, payload = a.expect(SEND_RESP)
        status = parse_u32_string(payload)
        check("空消息返回 SEND_RESP 状态 3",
              rid == req and status is not None and status[0] == SEND_BAD_REQUEST,
              f"rid={rid} resp={status}")

        req = a.next_req_id()
        a.send(SEND_REQ, req, struct.pack("!I", id_b) + b"x" * (MAX_MESSAGE_BYTES + 1))
        rid, payload = a.expect(SEND_RESP)
        status = parse_u32_string(payload)
        check("超长消息返回 SEND_RESP 状态 3",
              rid == req and status is not None and status[0] == SEND_BAD_REQUEST,
              f"rid={rid} resp={status}")

        print("\n[8] 客户端断开与列表更新")
        b.close()
        b = None

        entries = None
        deadline = time.time() + 3.0
        while time.time() < deadline:
            req = a.next_req_id()
            a.send(LIST_REQ, req)
            _, payload = a.expect(LIST_RESP)
            entries = parse_list(payload)
            if entries is not None and len(entries) == 1:
                break
            time.sleep(0.1)
        check("B 断开后列表只剩 1 个客户端", entries is not None and len(entries) == 1, str(entries))
        check("剩余客户端为 A", bool(entries) and entries[0][0] == id_a, str(entries))

        req = a.next_req_id()
        a.send(SEND_REQ, req, struct.pack("!I", id_b) + b"hello")
        rid, payload = a.expect(SEND_RESP)
        status = parse_u32_string(payload)
        check("向已断开的编号发消息返回 SEND_RESP 状态 1",
              rid == req and status is not None and status[0] == SEND_TARGET_NOT_FOUND,
              f"rid={rid} resp={status}")

    except (OSError, ConnectionError, ValueError, struct.error) as exc:
        FAILED += 1
        print(f"\n[错误] 测试中断：{exc}")
    finally:
        if a is not None:
            a.close()
        if b is not None:
            b.close()


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 5004
    print(f"连接服务端 {HOST}:{port} 开始测试…")
    run_tests(HOST, port)
    print(f"\n测试结果：{PASSED} 项通过，{FAILED} 项失败")
    if FAILED == 0:
        print("全部测试通过 ✓")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
