#!/usr/bin/env python3
"""A minimal RFC 6455 server for the WebSocket connector gates.

It speaks the wire itself (handshake, masked client frames, unmasked server
frames, text/binary, fragmentation, ping/pong, close) and logs what it saw.
It is deliberately not the same implementation as the MoonBit client.

Modes:
  * source peer: optional --expect-text checks the client's first text frame
    (the subscription), then --script runs actions (ping/text/binary/fragmented)
    and the connection stays open while the server drains later frames.
  * sink peer: no script/expect-text; it just logs every client frame.
"""
import argparse
import base64
import hashlib
import json
import socket
import ssl
import struct
import sys
import threading
import time

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def recv_exact(conn, n):
    out = b""
    while len(out) < n:
        chunk = conn.recv(n - len(out))
        if not chunk:
            raise ConnectionError("closed")
        out += chunk
    return out


def read_head(conn):
    out = b""
    while not out.endswith(b"\r\n\r\n"):
        out += recv_exact(conn, 1)
        if len(out) > 65536:
            raise ValueError("header too large")
    return out.decode("utf-8", "replace")


def read_frame(conn):
    head = recv_exact(conn, 2)
    b0, b1 = head[0], head[1]
    fin = bool(b0 & 0x80)
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    if length == 126:
        length = struct.unpack(">H", recv_exact(conn, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", recv_exact(conn, 8))[0]
    if not masked:
        raise ValueError("client frames must be masked")
    mask = recv_exact(conn, 4)
    payload = recv_exact(conn, length) if length else b""
    payload = bytes(payload[i] ^ mask[i % 4] for i in range(len(payload)))
    return fin, opcode, payload


def frame(opcode, payload, fin=True):
    first = (0x80 if fin else 0) | opcode
    n = len(payload)
    if n < 126:
        return bytes([first, n]) + payload
    if n <= 65535:
        return bytes([first, 126]) + struct.pack(">H", n) + payload
    return bytes([first, 127]) + struct.pack(">Q", n) + payload


class Peer:
    def __init__(self, facts_path, script, expect_text, token):
        self.facts_path = facts_path
        self.script = script
        self.expect_text = expect_text
        self.token = token
        self.lock = threading.Lock()
        self.next_conn = 1

    def fact(self, line):
        if not self.facts_path:
            return
        with self.lock, open(self.facts_path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()

    def handle(self, conn, cid):
        try:
            head = read_head(conn)
            lines = head.split("\r\n")
            request = lines[0].split(" ")
            path = request[1] if len(request) > 1 else ""
            headers = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            auth_ok = self.token is None or headers.get("authorization", "") == "Bearer " + self.token
            self.fact(
                "handshake connection=%d path=%s x_test=%s auth=%d upgrade=%s version=%s"
                % (cid, path, headers.get("x-test", "-"), 1 if auth_ok else 0,
                   headers.get("upgrade", "-"), headers.get("sec-websocket-version", "-"))
            )
            if (headers.get("upgrade", "").lower() != "websocket"
                    or headers.get("sec-websocket-version") != "13"
                    or "sec-websocket-key" not in headers
                    or not auth_ok):
                conn.sendall(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
                conn.close()
                return
            accept = base64.b64encode(
                hashlib.sha1((headers["sec-websocket-key"] + GUID).encode()).digest()
            ).decode()
            conn.sendall((
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
            ).encode())
            if self.expect_text is not None:
                fin, opcode, payload = read_frame(conn)
                actual = payload.decode("utf-8", "replace")
                self.fact(
                    "expect_text connection=%d fin=%d opcode=%d expected=%s actual=%s ok=%d"
                    % (cid, 1 if fin else 0, opcode, self.expect_text, actual,
                       1 if fin and opcode == 1 and actual == self.expect_text else 0)
                )
            for action in self.script:
                kind = action.get("type")
                value = action.get("value", "")
                if kind == "ping":
                    conn.sendall(frame(9, value.encode()))
                elif kind == "text":
                    conn.sendall(frame(1, value.encode()))
                elif kind == "binary":
                    conn.sendall(frame(2, value.encode()))
                elif kind == "fragmented":
                    raw = value.encode()
                    cut = len(raw) // 2
                    conn.sendall(frame(1, raw[:cut], fin=False))
                    conn.sendall(frame(0, raw[cut:], fin=True))
                else:
                    raise ValueError("unknown script action")
            while True:
                fin, opcode, payload = read_frame(conn)
                self.fact(
                    "frame connection=%d fin=%d opcode=%d payload=%s"
                    % (cid, 1 if fin else 0, opcode,
                       payload.decode("utf-8", "replace"))
                )
                if opcode == 8:
                    conn.sendall(frame(8, payload))
                    break
        except (ConnectionError, OSError, ValueError) as e:
            if str(e) not in ("closed",):
                self.fact("error connection=%d %s" % (cid, e))
        finally:
            try:
                conn.close()
            except OSError:
                pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", required=True)
    ap.add_argument("--facts", default=None)
    ap.add_argument("--script", default="[]", help="JSON list of actions")
    ap.add_argument("--expect-text", default=None)
    ap.add_argument("--token", default=None)
    ap.add_argument("--tls-cert", default=None)
    ap.add_argument("--tls-key", default=None)
    args = ap.parse_args()
    host, port_text = args.listen.rsplit(":", 1)
    script = json.loads(args.script)
    tls = None
    if args.tls_cert and args.tls_key:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(args.tls_cert, args.tls_key)
    peer = Peer(args.facts, script, args.expect_text, args.token)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind((host, int(port_text)))
    listener.listen(8)
    print("ws test server listening on %s:%s" % (host, port_text), flush=True)
    while True:
        conn, _ = listener.accept()
        if tls is not None:
            try:
                conn = tls.wrap_socket(conn, server_side=True)
            except (ssl.SSLError, OSError):
                conn.close()
                continue
        with peer.lock:
            cid = peer.next_conn
            peer.next_conn += 1
        threading.Thread(target=peer.handle, args=(conn, cid), daemon=True).start()


if __name__ == "__main__":
    sys.exit(main())
