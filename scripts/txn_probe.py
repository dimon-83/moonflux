#!/usr/bin/env python3
"""An independent C2 transaction probe (JSON commands over MFS).

Like `idempotent_probe.py`, this speaks the wire format itself (it only
borrows the frame/hello/MFB helpers) so the gate asserts the server's bytes,
not that the MoonBit client and server agree with each other.

Commands:
    hello <addr> [--token T]
        WELCOME capabilities; a C2 host advertises bit 1 (idempotent) and
        bit 2 (transactions).

    begin <addr> --producer-id N --epoch E [--timeout-ms MS]
    add <addr> --txn-id ID --producer-id N --epoch E --part T:P [--part ...]
    commit <addr> --txn-id ID --producer-id N --epoch E
    abort <addr> --txn-id ID --producer-id N --epoch E
    status <addr> --txn-id ID
        CMD_TXN_* against the coordinator (standalone serve or sc).

    marker <addr> --topic T --partition P --txn-id ID --kind commit|abort
    logstate <addr> --topic T --partition P
        CMD_TXN_* against a partition leader (standalone serve or data node).

    begin ... [--owner O]; commit ... [--offset G:T:P:N ...] [--group G
    --member M --generation E]; list <addr> --owner O [--state S];
    offsets <addr> --group G
        C4 coordinator extensions: owner/group/offset fields, group-fenced
        commits, owner transaction listing and committed-offset lookup.

    fetch-rc <addr> --topic T [--partition P] [--from N] [--max N]
        CMD_FETCH_READ_COMMITTED / CMD_FETCH_PARTITION_READ_COMMITTED (C3
        opt-in visibility): decodes the returned MFB frames itself and prints
        {"entries":[{offset,key,value}],"scan_end":N,"high_watermark":N}.

    produce <addr> --topic T [--partition P] --values a,b --producer-id N
            --epoch E --sequence S --txn-id ID [--txn-flags 1]
        CMD_PRODUCE/CMD_PRODUCE_PARTITION with an MFB v2 batch. The default
        flags=1 is transactional data; other flags let a gate prove that
        markers/unknown bits are refused on the produce path.

Every command exits 0 for a protocol-level answer (including CMD_ERR, which
is reported as {"ok": false, "error_code": .., "error": ..}); non-zero is
reserved for a transport/usage failure.
"""

from __future__ import annotations

import argparse
import json
import sys

from idempotent_probe import (
    CMD_ERR,
    CMD_OK,
    CMD_PRODUCE,
    CMD_PRODUCE_PARTITION,
    HELLO_CAP_IDEMPOTENT_PRODUCER,
    connect,
    decode_error,
    encode_v2,
    field,
    read_uleb128,
    request,
    uleb128,
)

HELLO_CAP_TRANSACTIONS = 2
HELLO_CAP_READ_COMMITTED = 4
HELLO_CAP_TXN_PIPELINE = 8
HELLO_CAP_BOTH = (
    HELLO_CAP_IDEMPOTENT_PRODUCER
    | HELLO_CAP_TRANSACTIONS
    | HELLO_CAP_READ_COMMITTED
    | HELLO_CAP_TXN_PIPELINE
)

CMD_TXN_BEGIN = 56
CMD_TXN_ADD_PARTITIONS = 57
CMD_TXN_COMMIT = 58
CMD_TXN_ABORT = 59
CMD_TXN_STATUS = 60
CMD_TXN_MARKER = 61
CMD_TXN_LOG_STATE = 62
CMD_FETCH_READ_COMMITTED = 63
CMD_FETCH_PARTITION_READ_COMMITTED = 64
CMD_TXN_LIST = 65
CMD_TXN_OFFSET_FETCH = 66


def emit(result: dict) -> int:
    print(json.dumps(result, sort_keys=True))
    return 0


def json_payload(obj: dict) -> bytes:
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def call_json(addr: str, cmd: int, obj: dict, caps: int, token: str | None) -> int:
    sock, server_caps = connect(addr, caps, token)
    try:
        reply_cmd, reply = request(sock, cmd, 2, json_payload(obj))
        if reply_cmd == CMD_ERR:
            code, msg = decode_error(reply)
            return emit({"ok": False, "error_code": code, "error": msg})
        if reply_cmd != CMD_OK:
            return emit({"ok": False, "error": f"unexpected cmd {reply_cmd}"})
        try:
            body = json.loads(reply.decode())
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return emit({"ok": False, "error": f"reply is not JSON: {exc}", "raw": reply.hex()[:120]})
        if not isinstance(body, dict):
            return emit({"ok": False, "error": "reply JSON is not an object", "raw": reply.hex()[:120]})
        out = {"ok": True}
        out.update(body)
        return emit(out)
    finally:
        sock.close()


def parse_parts(values: list[str] | None) -> list[dict]:
    parts = []
    for value in values or []:
        if ":" not in value:
            raise ValueError(f"--part must be topic:partition, got {value!r}")
        topic, index = value.rsplit(":", 1)
        parts.append({"topic": topic, "partition": int(index)})
    return parts


def cmd_hello(args) -> int:
    sock, caps = connect(args.addr, args.request_caps, args.token)
    sock.close()
    return emit({"ok": True, "caps": caps})


def cmd_begin(args) -> int:
    obj = {
        "producer_id": args.producer_id,
        "producer_epoch": args.epoch,
    }
    if args.timeout_ms is not None:
        obj["timeout_ms"] = args.timeout_ms
    if args.owner is not None:
        obj["owner"] = args.owner
    return call_json(args.addr, CMD_TXN_BEGIN, obj, args.request_caps, args.token)


def cmd_add(args) -> int:
    obj = {
        "txn_id": args.txn_id,
        "producer_id": args.producer_id,
        "producer_epoch": args.epoch,
        "partitions": parse_parts(args.part),
    }
    return call_json(args.addr, CMD_TXN_ADD_PARTITIONS, obj, args.request_caps, args.token)


def cmd_decide(args, cmd: int) -> int:
    obj = {
        "txn_id": args.txn_id,
        "producer_id": args.producer_id,
        "producer_epoch": args.epoch,
    }
    return call_json(args.addr, cmd, obj, args.request_caps, args.token)


def parse_offsets(values: list[str] | None) -> list[dict]:
    out = []
    for value in values or []:
        # group:topic:partition:offset (topic cannot contain ':')
        parts = value.split(":")
        if len(parts) != 4:
            raise ValueError(f"--offset must be group:topic:partition:offset, got {value!r}")
        group, topic, partition, offset = parts
        out.append({
            "group": group,
            "topic": topic,
            "partition": int(partition),
            "offset": int(offset),
        })
    return out


def cmd_commit(args) -> int:
    if args.offset or args.group or args.member:
        obj = {
            "txn_id": args.txn_id,
            "producer_id": args.producer_id,
            "producer_epoch": args.epoch,
        }
        offsets = parse_offsets(args.offset)
        if offsets:
            obj["offsets"] = offsets
        if args.group is not None:
            obj["group"] = args.group
        if args.member is not None:
            obj["member"] = args.member
        if args.generation is not None:
            obj["generation"] = args.generation
        return call_json(args.addr, CMD_TXN_COMMIT, obj, args.request_caps, args.token)
    return cmd_decide(args, CMD_TXN_COMMIT)


def cmd_list(args) -> int:
    obj = {"owner": args.owner}
    if args.state is not None:
        obj["state"] = args.state
    return call_json(args.addr, CMD_TXN_LIST, obj, args.request_caps, args.token)


def cmd_offsets(args) -> int:
    return call_json(
        args.addr, CMD_TXN_OFFSET_FETCH, {"group": args.group}, args.request_caps, args.token
    )


def cmd_abort(args) -> int:
    return cmd_decide(args, CMD_TXN_ABORT)


def cmd_status(args) -> int:
    return call_json(
        args.addr, CMD_TXN_STATUS, {"txn_id": args.txn_id}, args.request_caps, args.token
    )


def cmd_marker(args) -> int:
    obj = {
        "topic": args.topic,
        "partition": args.partition,
        "txn_id": args.txn_id,
        "kind": args.kind,
    }
    return call_json(args.addr, CMD_TXN_MARKER, obj, args.request_caps, args.token)


def cmd_logstate(args) -> int:
    obj = {"topic": args.topic, "partition": args.partition}
    return call_json(args.addr, CMD_TXN_LOG_STATE, obj, args.request_caps, args.token)


def cmd_raw(args) -> int:
    """Send an arbitrary payload to a transaction command (strict-input proof)."""
    sock, _server_caps = connect(args.addr, args.request_caps, args.token)
    try:
        payload = (
            bytes.fromhex(args.payload_hex)
            if args.payload_hex is not None
            else args.payload.encode()
        )
        reply_cmd, reply = request(sock, args.cmd, 2, payload)
        if reply_cmd == CMD_ERR:
            code, msg = decode_error(reply)
            return emit({"ok": False, "error_code": code, "error": msg})
        if reply_cmd != CMD_OK:
            return emit({"ok": False, "error": f"unexpected cmd {reply_cmd}"})
        try:
            body = json.loads(reply.decode())
        except (UnicodeDecodeError, json.JSONDecodeError):
            return emit({"ok": True, "raw_hex": reply.hex()})
        if isinstance(body, dict):
            out = {"ok": True}
            out.update(body)
            return emit(out)
        return emit({"ok": True, "raw": body})
    finally:
        sock.close()


def decode_record_blob(blob: bytes) -> list[tuple[bytes, bytes]]:
    """Decode MFB record headers/values; returns (key, value) pairs."""
    out = []
    off = 0
    while off < len(blob):
        total, off = read_uleb128(blob, off)
        end = off + total
        if end > len(blob):
            raise ValueError("record total_len exceeds blob")
        off += 8  # timestamp
        klen, off = read_uleb128(blob, off)
        key = blob[off : off + klen]
        off += klen
        vlen, off = read_uleb128(blob, off)
        value = blob[off : off + vlen]
        off += vlen
        hcount, off = read_uleb128(blob, off)
        for _ in range(hcount):
            hk, off = read_uleb128(blob, off)
            off += hk
            hv, off = read_uleb128(blob, off)
            off += hv
        if off != end:
            raise ValueError(f"record parse ended at {off}, expected {end}")
        out.append((key, value))
    return out


def decode_mfb_entries(frame: bytes) -> list[tuple[int, bytes, bytes]]:
    """Decode one MFB v1/v2 reply frame into (offset, key, value)."""
    if frame[0:3] != b"MFB":
        raise ValueError(f"bad MFB magic {frame[0:3]!r}")
    version = frame[3]
    if version not in (1, 2):
        raise ValueError(f"unsupported MFB version {version}")
    count = int.from_bytes(frame[20:24], "big")
    records_len = int.from_bytes(frame[24:28], "big")
    base = int.from_bytes(frame[8:16], "big", signed=True)
    off = 28
    if version == 2:
        # producer_id(8) + producer_epoch(4) + base_sequence(4) + txn_flags(1)
        off += 17
        txn_len, off = read_uleb128(frame, off)
        off += txn_len
    blob = frame[off : off + records_len]
    if len(blob) != records_len:
        raise ValueError("truncated records blob")
    records = decode_record_blob(blob)
    if len(records) != count:
        raise ValueError(f"record_count {count} != decoded {len(records)}")
    return [
        (base + i, key, value) for i, (key, value) in enumerate(records)
    ]


def decode_fetch_reply(payload: bytes) -> dict:
    """Decode the C3 fetch reply (batch frames + scan_end + optional hw)."""
    if len(payload) < 4:
        raise ValueError("short fetch reply")
    batches = int.from_bytes(payload[0:4], "big")
    off = 4
    entries = []
    for _ in range(batches):
        if off + 4 > len(payload):
            raise ValueError("truncated batch length")
        flen = int.from_bytes(payload[off : off + 4], "big")
        off += 4
        if off + flen > len(payload):
            raise ValueError("truncated batch frame")
        frame = payload[off : off + flen]
        off += flen
        for offset, key, value in decode_mfb_entries(frame):
            entries.append({
                "offset": offset,
                "key": key.decode("utf-8", errors="replace"),
                "value": value.decode("utf-8", errors="replace"),
            })
    if off + 8 > len(payload):
        raise ValueError("truncated scan_end")
    scan_end = int.from_bytes(payload[off : off + 8], "big", signed=True)
    off += 8
    high_watermark = None
    if len(payload) - off >= 8:
        high_watermark = int.from_bytes(payload[off : off + 8], "big", signed=True)
    return {
        "batches": batches,
        "entries": entries,
        "count": len(entries),
        "scan_end": scan_end,
        "high_watermark": high_watermark,
    }


def cmd_fetch_rc(args) -> int:
    """Send CMD_FETCH_READ_COMMITTED / CMD_FETCH_PARTITION_READ_COMMITTED."""
    sock, server_caps = connect(args.addr, args.request_caps, args.token)
    try:
        if server_caps & HELLO_CAP_READ_COMMITTED == 0:
            return emit({
                "ok": False,
                "error": "server did not advertise the read_committed capability",
                "server_caps": server_caps,
            })
        payload = bytearray(field(args.topic))
        if args.partition is not None:
            payload += uleb128(args.partition)
            cmd = CMD_FETCH_PARTITION_READ_COMMITTED
        else:
            cmd = CMD_FETCH_READ_COMMITTED
        payload += int(args.from_offset).to_bytes(8, "big", signed=True)
        payload += int(args.max).to_bytes(4, "big")
        reply_cmd, reply = request(sock, cmd, 2, bytes(payload))
        if reply_cmd == CMD_ERR:
            code, msg = decode_error(reply)
            return emit({"ok": False, "error_code": code, "error": msg})
        if reply_cmd != CMD_OK:
            return emit({"ok": False, "error": f"unexpected cmd {reply_cmd}"})
        try:
            body = decode_fetch_reply(reply)
        except (ValueError, IndexError) as exc:
            return emit({"ok": False, "error": f"bad fetch reply: {exc}"})
        out = {"ok": True, "server_caps": server_caps}
        out.update(body)
        return emit(out)
    finally:
        sock.close()


def cmd_produce(args) -> int:
    sock, caps = connect(args.addr, args.request_caps, args.token)
    try:
        if caps & HELLO_CAP_TRANSACTIONS == 0:
            return emit({
                "ok": False,
                "error": "server did not advertise transaction capability",
            })
        values = [v for v in args.values.split(",")] if args.values else []
        batch = encode_v2(
            -1,
            values,
            args.producer_id,
            args.epoch,
            args.sequence,
            args.txn_flags,
            args.txn_id.encode() if args.txn_id else b"",
            args.key.encode() if getattr(args, "key", None) else b"",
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

    def common(p, cap_default=HELLO_CAP_BOTH):
        p.add_argument("addr")
        p.add_argument("--token")
        p.add_argument(
            "--request-caps",
            type=int,
            default=cap_default,
            help="HELLO capability bits (0 simulates an old client)",
        )

    hello = sub.add_parser("hello")
    common(hello)
    hello.set_defaults(func=cmd_hello)

    begin = sub.add_parser("begin")
    common(begin)
    begin.add_argument("--producer-id", type=int, required=True)
    begin.add_argument("--epoch", type=int, required=True)
    begin.add_argument("--timeout-ms", type=int, default=None)
    begin.add_argument("--owner", default=None)
    begin.set_defaults(func=cmd_begin)

    add = sub.add_parser("add")
    common(add)
    add.add_argument("--txn-id", required=True)
    add.add_argument("--producer-id", type=int, required=True)
    add.add_argument("--epoch", type=int, required=True)
    add.add_argument("--part", action="append", default=[])
    add.set_defaults(func=cmd_add)

    for name, func in (("commit", cmd_commit), ("abort", cmd_abort)):
        p = sub.add_parser(name)
        common(p)
        p.add_argument("--txn-id", required=True)
        p.add_argument("--producer-id", type=int, required=True)
        p.add_argument("--epoch", type=int, required=True)
        if name == "commit":
            p.add_argument("--offset", action="append", default=[])
            p.add_argument("--group", default=None)
            p.add_argument("--member", default=None)
            p.add_argument("--generation", type=int, default=None)
        p.set_defaults(func=func)

    lst = sub.add_parser("list")
    common(lst)
    lst.add_argument("--owner", required=True)
    lst.add_argument("--state", default="all")
    lst.set_defaults(func=cmd_list)

    offs = sub.add_parser("offsets")
    common(offs)
    offs.add_argument("--group", required=True)
    offs.set_defaults(func=cmd_offsets)

    status = sub.add_parser("status")
    common(status)
    status.add_argument("--txn-id", required=True)
    status.set_defaults(func=cmd_status)

    marker = sub.add_parser("marker")
    common(marker)
    marker.add_argument("--topic", required=True)
    marker.add_argument("--partition", type=int, required=True)
    marker.add_argument("--txn-id", required=True)
    marker.add_argument("--kind", choices=["commit", "abort"], required=True)
    marker.set_defaults(func=cmd_marker)

    logstate = sub.add_parser("logstate")
    common(logstate)
    logstate.add_argument("--topic", required=True)
    logstate.add_argument("--partition", type=int, required=True)
    logstate.set_defaults(func=cmd_logstate)

    raw = sub.add_parser("raw")
    common(raw)
    raw.add_argument("--cmd", type=int, required=True)
    raw.add_argument("--payload", default="")
    raw.add_argument("--payload-hex", default=None)
    raw.set_defaults(func=cmd_raw)

    fetch_rc = sub.add_parser("fetch-rc")
    common(fetch_rc)
    fetch_rc.add_argument("--topic", required=True)
    fetch_rc.add_argument("--partition", type=int, default=None)
    fetch_rc.add_argument("--from", dest="from_offset", type=int, default=0)
    fetch_rc.add_argument("--max", type=int, default=100)
    fetch_rc.set_defaults(func=cmd_fetch_rc)

    produce = sub.add_parser("produce")
    common(produce)
    produce.add_argument("--topic", required=True)
    produce.add_argument("--partition", type=int, default=None)
    produce.add_argument("--values", default="")
    produce.add_argument("--key", default=None)
    produce.add_argument("--producer-id", type=int, required=True)
    produce.add_argument("--epoch", type=int, default=0)
    produce.add_argument("--sequence", type=int, default=0)
    produce.add_argument("--txn-id", default="")
    produce.add_argument("--txn-flags", type=int, default=1)
    produce.set_defaults(func=cmd_produce)

    args = parser.parse_args()
    try:
        return args.func(args)
    except (OSError, EOFError, ValueError, RuntimeError) as exc:
        print(json.dumps({"ok": False, "transport_error": str(exc)}))
        return 2


if __name__ == "__main__":
    sys.exit(main())
