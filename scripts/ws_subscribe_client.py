#!/usr/bin/env python3
"""A small RFC 6455 subscriber client for the ws-push gate.

Connects, authenticates with a bearer token, optionally checks a refusal, then
prints every received data message as `message <opcode> b64=<...> text=<...>`.
`--send-data` deliberately sends one text frame to exercise the server-push
role's refusal of inbound data; the expected response is a 1008 close.
"""
import argparse
import base64
import hashlib
import os
import socket
import struct
import sys

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def recv_exact(sock, n):
    out = b""
    while len(out) < n:
        chunk = sock.recv(n - len(out))
        if not chunk:
            raise ConnectionError("closed")
        out += chunk
    return out


def recv_head(sock):
    out = b""
    while b"\r\n\r\n" not in out:
        out += recv_exact(sock, 1)
        if len(out) > 65536:
            raise ValueError("header too large")
    return out.decode("utf-8", "replace")


def send_frame(sock, opcode, payload):
    mask = os.urandom(4)
    n = len(payload)
    if n < 126:
        head = bytes([0x80 | opcode, 0x80 | n])
    elif n <= 65535:
        head = bytes([0x80 | opcode, 0x80 | 126]) + struct.pack(">H", n)
    else:
        head = bytes([0x80 | opcode, 0x80 | 127]) + struct.pack(">Q", n)
    body = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(head + mask + body)


def recv_frame(sock):
    first, second = recv_exact(sock, 2)
    opcode = first & 0x0F
    n = second & 0x7F
    if second & 0x80:
        raise ValueError("server frame unexpectedly masked")
    if n == 126:
        n = struct.unpack(">H", recv_exact(sock, 2))[0]
    elif n == 127:
        n = struct.unpack(">Q", recv_exact(sock, 8))[0]
    return first, opcode, recv_exact(sock, n)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--path", default="/ws")
    ap.add_argument("--token", required=True)
    ap.add_argument("--count", type=int, default=0)
    ap.add_argument("--timeout", type=float, default=10.0)
    ap.add_argument("--expect-reject", action="store_true")
    ap.add_argument("--send-data", action="store_true")
    args = ap.parse_args()

    sock = socket.create_connection(("127.0.0.1", args.port), timeout=5)
    sock.settimeout(args.timeout)
    key = base64.b64encode(os.urandom(16)).decode()
    request = (
        "GET %s HTTP/1.1\r\nHost: 127.0.0.1:%d\r\nUpgrade: websocket\r\n"
        "Connection: Upgrade\r\nSec-WebSocket-Key: %s\r\n"
        "Sec-WebSocket-Version: 13\r\nAuthorization: Bearer %s\r\n\r\n"
    ) % (args.path, args.port, key, args.token)
    sock.sendall(request.encode())
    head = recv_head(sock)
    status = int(head.split(" ", 2)[1])
    if status != 101:
        if args.expect_reject:
            print("rejected %d" % status, flush=True)
            sock.close()
            return 0
        print("handshake failed with status %d" % status, flush=True)
        sock.close()
        return 1
    expected = base64.b64encode(
        hashlib.sha1((key + GUID).encode()).digest()
    ).decode()
    if ("Sec-WebSocket-Accept: " + expected) not in head:
        print("bad Sec-WebSocket-Accept", flush=True)
        sock.close()
        return 1
    print("handshake_ok", flush=True)

    if args.send_data:
        send_frame(sock, 1, b"not-a-publisher")
        while True:
            try:
                first, opcode, payload = recv_frame(sock)
            except (ConnectionError, OSError):
                print("connection_closed", flush=True)
                sock.close()
                return 0
            if opcode == 8:
                code = struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else 0
                print("close %d" % code, flush=True)
                sock.close()
                return 0
            print("ignored_frame opcode=%d" % opcode, flush=True)

    for _ in range(args.count):
        while True:
            first, opcode, payload = recv_frame(sock)
            if opcode == 1:
                print(
                    "message 1 b64=%s text=%s"
                    % (base64.b64encode(payload).decode(), payload.decode("utf-8", "replace")),
                    flush=True,
                )
                break
            if opcode == 2:
                print(
                    "message 2 b64=%s text=%s"
                    % (base64.b64encode(payload).decode(), payload.decode("utf-8", "replace")),
                    flush=True,
                )
                break
            if opcode == 8:
                print("close %d" % (struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else 0), flush=True)
                sock.close()
                return 1
    sock.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
