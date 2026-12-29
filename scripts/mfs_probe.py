#!/usr/bin/env python3
"""An independent MFS client, in Python (P12).

Why this exists: the security gate has to prove that a *client* identity
cannot issue a node command (a forged REGISTER or SYNC_ACK moves the high
watermark every committed read is built on). The moonflux CLI cannot send
a command it does not believe in, so the assertion would be about the CLI
rather than about the server. This probe writes the frames itself — which
also makes it a second, independent implementation of the wire format,
the same "crosscheck from outside" stance the protocol gate takes.

Frame (v2), big-endian:

    "MFS" | version(1) | cmd(1) | rid(u32) | length(u32) | payload

Field (a string inside a payload): uleb128 length | utf-8 bytes.
Integer: uleb128.

Usage:
    mfs_probe.py <host:port> --cmd N [--token T] [--payload hex|node:ID:ROLE:ADDR:LEO]
                 [--json] [--tls-ca CA [--tls-cert C --tls-key K]]
"""

# The `str | None` annotations below are 3.10+ syntax; this keeps the probe
# runnable on the Python that ships with macOS (3.9) instead of quietly
# making "python3" mean "python3.10+" for anyone running the security gate.
from __future__ import annotations

import argparse
import json
import socket
import ssl
import sys

MAGIC = b"MFS"
VERSION = 2

CMD_HELLO = 1
CMD_WELCOME = 2
CMD_ERR = 6
CMD_REGISTER = 7
CMD_AUTH = 35
CMD_RUN_REPORT = 38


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


def node_record(node_id: str, role: str, address: str, leo: int = 0) -> bytes:
    """The node report as `encode_node_full` writes it, with no
    per-partition section (the optional tail)."""
    return field(node_id) + field(role) + field(address) + uleb128(leo) + uleb128(0)


def run_record(
    run_id: str,
    task: str,
    revision: int,
    address: str,
    pid: int,
    data_dir: str,
    progress: int,
    stopped: bool,
) -> bytes:
    """The run report as `encode_run` writes it (empty platform state)."""
    wire_progress = 0 if progress < 0 else progress + 1
    return (
        field(run_id)
        + field(task)
        + uleb128(revision)
        + field(address)
        + uleb128(pid)
        + field(data_dir)
        + uleb128(wire_progress)
        + (b"\x01" if stopped else b"\x00")
        + field("")
    )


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


def read_field(data: bytes, offset: int) -> tuple[str, int]:
    length, offset = read_uleb128(data, offset)
    end = offset + length
    if end > len(data):
        raise ValueError("truncated field")
    return data[offset:end].decode(errors="replace"), end


def decode_runs(payload: bytes) -> list[dict]:
    """The CMD_RUN_LIST reply as `encode_runs` writes it, decoded without
    using the MoonBit client so a gate can inspect fields the CLI does not
    print."""
    count, offset = read_uleb128(payload, 0)
    runs = []
    for _ in range(count):
        size, offset = read_uleb128(payload, offset)
        end = offset + size
        if end > len(payload):
            raise ValueError("truncated run record")
        record = payload[offset:end]
        offset = end
        pos = 0
        run_id, pos = read_field(record, pos)
        task, pos = read_field(record, pos)
        revision, pos = read_uleb128(record, pos)
        address, pos = read_field(record, pos)
        pid, pos = read_uleb128(record, pos)
        data_dir, pos = read_field(record, pos)
        wire_progress, pos = read_uleb128(record, pos)
        if pos >= len(record):
            raise ValueError("truncated stopped flag")
        stopped = record[pos] != 0
        pos += 1
        state, pos = read_field(record, pos)
        if pos != len(record):
            raise ValueError("trailing bytes in a run record")
        runs.append(
            {
                "id": run_id,
                "task": task,
                "revision": revision,
                "address": address,
                "pid": pid,
                "data_dir": data_dir,
                "progress": -1 if wire_progress == 0 else wire_progress - 1,
                "stopped": stopped,
                "state": state,
            }
        )
    if offset != len(payload):
        raise ValueError("trailing bytes after the run table")
    return runs


def connect(addr: str, tls_ca: str | None, tls_cert: str | None, tls_key: str | None):
    host, port_text = addr.rsplit(":", 1)
    raw = socket.create_connection((host, int(port_text)), timeout=5)
    if tls_ca is None:
        return raw
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(tls_ca)
    context.check_hostname = True
    if tls_cert:
        context.load_cert_chain(tls_cert, tls_key)
    return context.wrap_socket(raw, server_hostname=host)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("addr")
    parser.add_argument("--cmd", type=int, required=True)
    parser.add_argument("--rid", type=int, default=1)
    parser.add_argument("--token")
    parser.add_argument(
        "--payload",
        default="",
        help="hex bytes, or node:ID:ROLE:LEO:ADDR, or run:ID|TASK|REV|ADDR|PID|DIR|PROGRESS|STOPPED",
    )
    parser.add_argument("--raw-reply", action="store_true",
                        help="print the reply payload as hex")
    parser.add_argument(
        "--decode",
        choices=["runs"],
        help="decode the reply instead of printing it as text (runs: CMD_RUN_LIST)",
    )
    parser.add_argument("--tls-ca")
    parser.add_argument("--tls-cert")
    parser.add_argument("--tls-key")
    args = parser.parse_args()

    if args.payload.startswith("node:"):
        _, node_id, role, leo, address = args.payload.split(":", 4)
        payload = node_record(node_id, role, address, int(leo))
    elif args.payload.startswith("run:"):
        (
            run_id,
            task,
            revision,
            address,
            pid,
            data_dir,
            progress,
            stopped,
        ) = args.payload[4:].split("|", 7)
        payload = run_record(
            run_id,
            task,
            int(revision),
            address,
            int(pid),
            data_dir,
            int(progress),
            stopped == "1",
        )
    elif args.payload:
        payload = bytes.fromhex(args.payload)
    else:
        payload = b""

    try:
        sock = connect(args.addr, args.tls_ca, args.tls_cert, args.tls_key)
    except (OSError, ssl.SSLError) as error:
        print(f"connect: {error}")
        return 2

    try:
        sock.sendall(frame(CMD_HELLO, 0, (1).to_bytes(4, "big") + (0).to_bytes(4, "big")))
        cmd, reply = recv_frame(sock)
        if cmd != CMD_WELCOME:
            if cmd == CMD_ERR:
                code, message = decode_error(reply)
                print(f"refused during handshake (code {code}): {message}")
            else:
                print(f"unexpected handshake reply: cmd {cmd}")
            return 3
        if args.token is not None:
            sock.sendall(frame(CMD_AUTH, 0, args.token.encode()))
            cmd, reply = recv_frame(sock)
            if cmd == CMD_ERR:
                code, message = decode_error(reply)
                print(f"REFUSED-AUTH {code}: {message}")
                return 4
        sock.sendall(frame(args.cmd, args.rid, payload))
        cmd, reply = recv_frame(sock)
    except (EOFError, ValueError, OSError) as error:
        print(f"protocol: {error}")
        return 5
    finally:
        sock.close()

    if cmd == CMD_ERR:
        code, message = decode_error(reply)
        print(f"REFUSED {code}: {message}")
        return 10
    if args.decode == "runs":
        try:
            print(json.dumps(decode_runs(reply), ensure_ascii=False))
        except ValueError as error:
            print(f"decode runs: {error}")
            return 6
        return 0
    if args.raw_reply:
        print(f"OK cmd={cmd} payload={reply.hex()}")
    else:
        print(f"ACCEPTED cmd={cmd} payload={reply.decode(errors='replace')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
