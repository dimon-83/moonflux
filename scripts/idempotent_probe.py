#!/usr/bin/env python3
"""An independent C1 idempotent-producer probe (MFB v2 over MFS).

The CLI is intentionally single-shot: each invocation opens a new
connection, so a retry is a *new* process using the same
(producer_id, epoch, base_sequence). That is exactly the lost-ack /
process-restart case the partition's dedup window must handle. The
probe writes and validates the wire format itself instead of calling the
MoonBit client, so the gate is not asserting that the client and server
agree with each other.

Commands:
    init <addr> [--producer-id N] [--token T]
        CMD_INIT_PRODUCER (53); prints {"ok":true,"producer_id":..,"producer_epoch":..}

    produce <addr> --topic T [--partition N] [--values a,b]
            --producer-id N --epoch E --sequence S [--token T]
        CMD_PRODUCE/CMD_PRODUCE_PARTITION with an MFB v2 batch. Without
        --producer-id it sends a legacy v1 batch (the old path).

    hello <addr> [--token T]
        Prints the WELCOME capabilities (0 for an old server).

Every command exits 0 for a protocol-level answer (including CMD_ERR,
which is reported as {"ok":false,...}); non-zero is reserved for a
transport/usage failure, so a gate can distinguish "server refused" from
"test could not run".
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import zlib

MAGIC = b"MFS"
VERSION = 2
CMD_HELLO = 1
CMD_WELCOME = 2
CMD_PRODUCE = 3
CMD_OK = 5
CMD_ERR = 6
CMD_PRODUCE_PARTITION = 20
CMD_INIT_PRODUCER = 53
HELLO_CAP_IDEMPOTENT_PRODUCER = 1


def uleb128(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def read_uleb128(data: bytes, offset: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if offset >= len(data):
            raise ValueError("truncated uleb128")
        byte = data[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, offset
        shift += 7


def frame(cmd: int, rid: int, payload: bytes = b"") -> bytes:
    return (
        MAGIC
        + bytes([VERSION, cmd])
        + rid.to_bytes(4, "big")
        + len(payload).to_bytes(4, "big")
        + payload
    )


def field(text: str) -> bytes:
    raw = text.encode()
    return uleb128(len(raw)) + raw


def hello_payload(caps: int) -> bytes:
    return (1).to_bytes(4, "big") + (0).to_bytes(4, "big") + caps.to_bytes(4, "big")


def recv_frame(sock) -> tuple[int, bytes]:
    header = b""
    while len(header) < 13:
        chunk = sock.recv(13 - len(header))
        if not chunk:
            raise EOFError("peer closed before a reply")
        header += chunk
    if header[0:3] != MAGIC:
        raise ValueError(f"bad frame magic: {header[0:3]!r}")
    cmd = header[4]
    length = int.from_bytes(header[9:13], "big")
    payload = b""
    while len(payload) < length:
        chunk = sock.recv(length - len(payload))
        if not chunk:
            raise EOFError("peer closed mid-payload")
        payload += chunk
    return cmd, payload


def decode_error(payload: bytes) -> tuple[int, str]:
    code = int.from_bytes(payload[0:4], "big")
    return code, payload[4:].decode(errors="replace")


def request(sock, cmd: int, rid: int, payload: bytes) -> tuple[int, bytes]:
    sock.sendall(frame(cmd, rid, payload))
    return recv_frame(sock)


def connect(addr: str, caps: int, token: str | None):
    host, port = addr.rsplit(":", 1)
    sock = socket.create_connection((host, int(port)), timeout=5)
    sock.settimeout(5)
    reply_cmd, reply = request(sock, CMD_HELLO, 0, hello_payload(caps))
    if reply_cmd == CMD_ERR:
        raise RuntimeError(f"HELLO rejected: {decode_error(reply)}")
    if reply_cmd != CMD_WELCOME:
        raise RuntimeError(f"expected WELCOME, got cmd {reply_cmd}")
    if len(reply) == 8:
        server_caps = 0
    elif len(reply) == 12:
        server_caps = int.from_bytes(reply[8:12], "big")
    else:
        raise RuntimeError(f"malformed WELCOME payload of {len(reply)} bytes")
    if token is not None:
        auth_cmd, auth = request(sock, 35, 1, token.encode())
        if auth_cmd != CMD_OK:
            raise RuntimeError(f"AUTH rejected: {decode_error(auth) if auth_cmd == CMD_ERR else auth_cmd}")
    return sock, server_caps


def encode_record(value: bytes, key: bytes = b"") -> bytes:
    body = (
        (0).to_bytes(8, "big", signed=True)
        + uleb128(len(key))
        + key
        + uleb128(len(value))
        + value
        + uleb128(0)  # headers
    )
    return uleb128(len(body)) + body


def encode_v1(base_offset: int, values: list[str]) -> bytes:
    blob = b"".join(encode_record(v.encode()) for v in values)
    crc_input = (
        len(values).to_bytes(4, "big")
        + len(blob).to_bytes(4, "big")
        + blob
    )
    crc = zlib.crc32(crc_input) & 0xFFFFFFFF
    return (
        b"MFB"
        + b"\x01"
        + (20 + len(blob)).to_bytes(4, "big")
        + base_offset.to_bytes(8, "big", signed=True)
        + crc.to_bytes(4, "big")
        + crc_input
    )


def encode_v2(
    base_offset: int,
    values: list[str],
    producer_id: int,
    epoch: int,
    base_sequence: int,
    txn_flags: int = 0,
    txn_id: bytes = b"",
    key: bytes = b"",
) -> bytes:
    blob = b"".join(encode_record(v.encode(), key) for v in values)
    crc_input = (
        len(values).to_bytes(4, "big")
        + len(blob).to_bytes(4, "big")
        + producer_id.to_bytes(8, "big", signed=True)
        + epoch.to_bytes(4, "big")
        + base_sequence.to_bytes(4, "big")
        + bytes([txn_flags])
        + uleb128(len(txn_id))
        + txn_id
        + blob
    )
    crc = zlib.crc32(crc_input) & 0xFFFFFFFF
    return (
        b"MFB"
        + b"\x02"
        + (8 + 4 + len(crc_input)).to_bytes(4, "big")
        + base_offset.to_bytes(8, "big", signed=True)
        + crc.to_bytes(4, "big")
        + crc_input
    )


def emit(result: dict) -> int:
    print(json.dumps(result, sort_keys=True))
    return 0


def cmd_init(args) -> int:
    sock, caps = connect(args.addr, args.request_caps, args.token)
    try:
        if caps == 0:
            return emit({"ok": False, "error": "server did not advertise idempotent producer capability"})
        rid = 2
        requested = -1 if args.producer_id is None else args.producer_id
        reply_cmd, reply = request(
            sock, CMD_INIT_PRODUCER, rid, requested.to_bytes(8, "big", signed=True)
        )
        if reply_cmd == CMD_ERR:
            code, msg = decode_error(reply)
            return emit({"ok": False, "error_code": code, "error": msg})
        if reply_cmd != CMD_OK:
            return emit({"ok": False, "error": f"unexpected cmd {reply_cmd}"})
        producer_id = int.from_bytes(reply[0:8], "big", signed=True)
        epoch = int.from_bytes(reply[8:12], "big")
        return emit({"ok": True, "producer_id": producer_id, "producer_epoch": epoch})
    finally:
        sock.close()


def cmd_hello(args) -> int:
    sock, caps = connect(args.addr, args.request_caps, args.token)
    sock.close()
    return emit({"ok": True, "caps": caps})


def cmd_produce(args) -> int:
    sock, caps = connect(args.addr, args.request_caps, args.token)
    try:
        values = [v for v in args.values.split(",")] if args.values else []
        if args.producer_id is None:
            batch = encode_v1(-1, values)
        else:
            if caps & HELLO_CAP_IDEMPOTENT_PRODUCER == 0:
                return emit({
                    "ok": False,
                    "error": "server did not advertise idempotent producer capability",
                })
            batch = encode_v2(
                -1,
                values,
                args.producer_id,
                args.epoch,
                args.sequence,
                args.txn_flags,
                args.txn_id.encode() if args.txn_id else b"",
            )
        payload = bytearray(field(args.topic))
        if args.partition is not None:
            payload += uleb128(args.partition)
            cmd = CMD_PRODUCE_PARTITION
        else:
            cmd = CMD_PRODUCE
        payload += batch
        reply_cmd, reply = request(sock, cmd, 2, bytes(payload))
        if reply_cmd == CMD_ERR:
            code, msg = decode_error(reply)
            return emit({"ok": False, "error_code": code, "error": msg})
        if reply_cmd != CMD_OK:
            return emit({"ok": False, "error": f"unexpected cmd {reply_cmd}"})
        base = int.from_bytes(reply[0:8], "big", signed=True)
        count = int.from_bytes(reply[8:12], "big")
        return emit({"ok": True, "base": base, "count": count})
    finally:
        sock.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p):
        p.add_argument("addr")
        p.add_argument("--token")
        p.add_argument(
            "--request-caps",
            type=int,
            default=HELLO_CAP_IDEMPOTENT_PRODUCER,
            help="HELLO capability bits (0 simulates an old client)",
        )

    init = sub.add_parser("init")
    common(init)
    init.add_argument("--producer-id", type=int, default=None)
    init.set_defaults(func=cmd_init)

    hello = sub.add_parser("hello")
    common(hello)
    hello.set_defaults(func=cmd_hello)

    produce = sub.add_parser("produce")
    common(produce)
    produce.add_argument("--topic", required=True)
    produce.add_argument("--partition", type=int, default=None)
    produce.add_argument("--values", default="")
    produce.add_argument("--producer-id", type=int, default=None)
    produce.add_argument("--epoch", type=int, default=0)
    produce.add_argument("--sequence", type=int, default=0)
    produce.add_argument("--txn-flags", type=int, default=0)
    produce.add_argument("--txn-id", default="")
    produce.set_defaults(func=cmd_produce)

    args = parser.parse_args()
    try:
        return args.func(args)
    except (OSError, EOFError, ValueError, RuntimeError) as exc:
        print(json.dumps({"ok": False, "transport_error": str(exc)}))
        return 2


if __name__ == "__main__":
    sys.exit(main())
