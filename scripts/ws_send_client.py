#!/usr/bin/env python3
"""A small RFC 6455 client for the inbound ws-server gate.

It performs the handshake with a bearer token and X-Moonflux-Key, sends masked
text/binary/fragmented messages, and optionally waits for text acknowledgements.
`--expect-reject` makes a non-101 handshake a success (for auth/HTTP refusals).
"""
import argparse
import base64
import hashlib
import json
import os
import socket
import struct
import sys
import time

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


def send_frame(sock, opcode, payload, fin=True):
    mask = os.urandom(4)
    first = (0x80 if fin else 0) | opcode
    n = len(payload)
    if n < 126:
        head = bytes([first, 0x80 | n])
    elif n <= 65535:
        head = bytes([first, 0x80 | 126]) + struct.pack(">H", n)
    else:
        head = bytes([first, 0x80 | 127]) + struct.pack(">Q", n)
    cellular = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(head + mask + cellular)


def recv_frame(sock):
    head = recv_exact(sock, 2)
    opcode = head[0] & 0x0F
    fin = bool(head[0] & 0x80)
    if head[1] & 0x80:
        raise ValueError("server frame was masked")
    length = head[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", recv_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", recv_exact(sock, 8))[0]
    return fin, opcode, recv_exact(sock, length) if length else b""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--path", default="/ws")
    ap.add_argument("--token", required=True)
    ap.add_argument("--key", default="")
    ap.add_argument("--send", action="append", default=[],
                    help="text:VALUE, binary:VALUE or frag:VALUE (repeatable)")
    ap.add_argument("--expect-acks", type=int, default=0)
    ap.add_argument("--expect-reject", action="store_true")
    ap.add_argument("--timeout", type=float, default=5.0)
    args = ap.parse_args()
    sock = socket.create_connection(("127.0.0.1", args.port), timeout=args.timeout)
    key = base64.b64encode(os.urandom(16)).decode()
    headers = [
        ("Host", "127.0.0.1:%d" % args.port),
        ("Upgrade", "websocket"),
        ("Connection", "Upgrade"),
        ("Sec-WebSocket-Key", key),
        ("Sec-WebSocket-Version", "13"),
        ("Authorization", "Bearer " + args.token),
    ]
    if args.key:
        headers.append(("X-Moonflux-Key", args.key))
    request = "GET %s HTTP/1.1\r\n" % args.path
    request += "".join("%s: %s\r\n" % pair for pair in headers)
    request += "\r\n"
    sock.sendall(request.encode())
    head = recv_head(sock)
    status = head.split("\r\n", 1)[0]
    if args.expect_reject:
        if status.startswith("HTTP/1.1 101"):
            raise SystemExit("expected a rejected handshake, got 101")
        print("rejected " + status)
        return 0
    if not status.startswith("HTTP/1.1 101"):
        print(head)
        return 1
    accept = base64.b64encode(
        hashlib.sha1((key + GUID).encode()).digest()
    ).decode()
    if ("Sec-WebSocket-Accept: " + accept) not in head:
        raise SystemExit("accept key mismatch")
    print("handshake_ok")
    for item in args.send:
        kind, value = item.split(":", 1)
        if kind == "text":
            send_frame(sock, 1, value.encode())
        elif kind == "binary":
            send_frame(sock, 2, value.encode())
        elif kind == "frag":
            raw = value.encode()
            cut = len(raw) // 2
            send_frame(sock, 1, raw[:cut], fin=False)
            send_frame(sock, 0, raw[cut:], fin=True)
        else:
            raise SystemExit("unknown --send kind " + kind)
    for _ in range(args.expect_acks):
        fin, opcode, payload = recv_frame(sock)
        if opcode != 1:
            raise SystemExit("expected a text ack, got opcode %d" % opcode)
        text = payload.decode("utf-8", "replace")
        try:
            doc = json.loads(text)
        except json.JSONDecodeError:
            raise SystemExit("ack is not JSON: %r" % text)
        if doc.get("accepted") != 1:
            raise SystemExit("ack did not report one accepted message: %r" % text)
        print("ack " + text)
    send_frame(sock, 8, b"")
    sock.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
