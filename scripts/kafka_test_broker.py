#!/usr/bin/env python3
"""A minimal Kafka broker — the P20 gate's independent peer.

Deliberately not a library: the gate's job is to assert against bytes on
the wire, so this speaks the pinned protocol versions straight from the
Kafka definitions (ApiVersions v0, Metadata v1, ListOffsets v1,
Produce v3, Fetch v4), **verifies the CRC-32C of every record batch it
is handed and parses the records**, assigns offsets, and serves them
back. Same spirit as mfs_probe.py and mqtt_test_broker.py: the
assertions are about the server side of the wire, not about what the
client believes it sent.

CRC-32C is re-implemented here from the polynomial and pinned by the
standard check value at startup — two hand-rolled implementations must
not agree by sharing a mistake.

Usage:
  kafka_test_broker.py --listen 127.0.0.1:19901 --topic events \
      --facts broker.facts --received received.txt \
      [--produce-version-max N]   # advertise a lower Produce ceiling
"""
import argparse
import gzip
import json
import ssl
import zlib
import socket
import struct
import sys
import threading
import time

API_PRODUCE = 0
API_FETCH = 1
API_LIST_OFFSETS = 2
API_METADATA = 3
API_API_VERSIONS = 18
API_INIT_PRODUCER_ID = 22
API_ADD_PARTITIONS_TO_TXN = 24
API_END_TXN = 26
API_SASL_HANDSHAKE = 17
API_OFFSET_COMMIT = 8
API_OFFSET_FETCH = 9
API_FIND_COORDINATOR = 10
API_JOIN_GROUP = 11
API_HEARTBEAT = 12
API_LEAVE_GROUP = 13
API_SYNC_GROUP = 14

NODE_ID = 1

# ---------------------------------------------------------------------------
# CRC-32C (Castagnoli), table-driven — the anchor that keeps this peer
# and the MoonBit client from agreeing on the same wrong polynomial.

def _build_table():
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (0x82F63B78 ^ (c >> 1)) if (c & 1) else (c >> 1)
        table.append(c)
    return table


_CRC32C_TABLE = _build_table()


def crc32c(data):
    c = 0xFFFFFFFF
    for byte in data:
        c = _CRC32C_TABLE[(c ^ byte) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


assert crc32c(b"123456789") == 0xE3069283, "CRC-32C self-check failed"


# ---------------------------------------------------------------------------
# Wire primitives

class Reader:
    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, n):
        if self.pos + n > len(self.data):
            raise ValueError("truncated")
        out = self.data[self.pos:self.pos + n]
        self.pos += n
        return out

    def i16(self):
        return struct.unpack(">h", self.take(2))[0]

    def i32(self):
        return struct.unpack(">i", self.take(4))[0]

    def i64(self):
        return struct.unpack(">q", self.take(8))[0]

    def u8(self):
        return self.take(1)[0]

    def string(self):
        n = self.i16()
        if n < 0:
            return None
        return self.take(n).decode("utf-8", "replace")

    def bytes_field(self):
        n = self.i32()
        if n < 0:
            return b""
        return self.take(n)

    def remaining(self):
        return len(self.data) - self.pos


def w_i16(v):
    return struct.pack(">h", v)


def w_i32(v):
    return struct.pack(">i", v)


def w_i64(v):
    return struct.pack(">q", v)


def w_string(s):
    if s is None:
        return w_i16(-1)
    raw = s.encode("utf-8")
    return w_i16(len(raw)) + raw


def w_bytes(b):
    return w_i32(len(b)) + b


def read_frame(conn):
    head = conn.recv(4)
    while len(head) < 4:
        more = conn.recv(4 - len(head))
        if not more:
            raise ConnectionError("closed")
        head += more
    size = struct.unpack(">i", head)[0]
    body = b""
    while len(body) < size:
        more = conn.recv(size - len(body))
        if not more:
            raise ConnectionError("closed mid-frame")
        body += more
    return body


def zigzag_encode(value):
    return (value << 1) ^ (value >> 63) if value < 0 else (value << 1)


def write_varint(out, value):
    value &= 0xFFFFFFFFFFFFFFFF
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return


def build_batch(records, base, compress=False):
    """Reconstruct one batch from parsed records (headers included)."""
    base_ts = records[0]["timestamp"] if records else 0
    max_ts = max((r["timestamp"] for r in records), default=base_ts)
    raw = bytearray()
    for i, rec in enumerate(records):
        body = bytearray()
        body.append(0)  # record attributes
        write_varint(body, zigzag_encode(rec["timestamp"] - base_ts))
        write_varint(body, zigzag_encode(i))
        if rec["key"]:
            write_varint(body, zigzag_encode(len(rec["key"])))
            body += rec["key"]
        else:
            write_varint(body, zigzag_encode(-1))
        write_varint(body, zigzag_encode(len(rec["value"])))
        body += rec["value"]
        headers = rec.get("headers", [])
        write_varint(body, zigzag_encode(len(headers)))
        for hk, hv in headers:
            if isinstance(hk, str):
                hk = hk.encode("utf-8")
            if isinstance(hv, str):
                hv = hv.encode("utf-8")
            write_varint(body, zigzag_encode(len(hk)))
            body += hk
            write_varint(body, zigzag_encode(len(hv)))
            body += hv
        write_varint(raw, zigzag_encode(len(body)))
        raw += body
    payload = gzip.compress(bytes(raw)) if compress else bytes(raw)
    covered = struct.pack(">h", 1 if compress else 0)  # attributes: codec
    covered += struct.pack(">i", len(records) - 1)
    covered += struct.pack(">q", base_ts)
    covered += struct.pack(">q", max_ts)
    covered += struct.pack(">q", -1)
    covered += struct.pack(">h", -1)
    covered += struct.pack(">i", -1)
    covered += struct.pack(">i", len(records))
    covered += payload
    crc = crc32c(covered)
    out = struct.pack(">q", base)
    out += struct.pack(">i", 9 + len(covered))
    out += struct.pack(">i", -1)
    out += struct.pack(">B", 2)
    out += struct.pack(">I", crc)
    out += covered
    return out


def build_compressed_batch(records, base):
    """Backwards-compatible wrapper for gzip-stored batches."""
    return build_batch(records, base, True)


def zigzag_decode(value):
    return (value >> 1) ^ -(value & 1)


def read_varint(reader):
    shift = 0
    value = 0
    while True:
        digit = reader.u8()
        value |= (digit & 0x7F) << shift
        if not digit & 0x80:
            return value
        shift += 7


# ---------------------------------------------------------------------------
# RecordBatch v2 parsing (the broker verifies what it is handed)

def parse_batch(blob):
    """Returns (base_offset, records, codec) or raises."""
    if len(blob) < 61:
        raise ValueError("batch shorter than its header")
    base = struct.unpack(">q", blob[0:8])[0]
    batch_len = struct.unpack(">i", blob[8:12])[0]
    magic = blob[16]
    crc = struct.unpack(">I", blob[17:21])[0]
    if magic != 2:
        raise ValueError("magic %d" % magic)
    if 12 + batch_len != len(blob):
        raise ValueError("batch length %d does not match %d bytes"
                         % (batch_len, len(blob)))
    covered = blob[21:]
    if crc32c(covered) != crc:
        raise ValueError("CRC-32C mismatch")
    r = Reader(covered)
    attrs = r.i16()
    codec = attrs & 0x07
    if codec not in (0, 1):
        raise ValueError("batch uses codec %d, which is not supported "
                         "(only gzip and uncompressed are readable)" % codec)
    _last_offset_delta = r.i32()
    first_ts = r.i64()
    _max_ts = r.i64()
    _producer_id = r.i64()
    _producer_epoch = r.i16()
    _base_sequence = r.i32()
    count = r.i32()
    if codec == 1:
        # the records section is compressed; the CRC (verified above)
        # covered the COMPRESSED bytes, so inflate only after it passed
        compressed = covered[r.pos:]
        try:
            plain = gzip.decompress(compressed)
        except OSError:
            plain = zlib.decompress(compressed)
        r = Reader(plain)
    records = []
    for _ in range(count):
        rlen = zigzag_decode(read_varint(r))
        end = r.pos + rlen
        _attrs = r.u8()
        ts_delta = zigzag_decode(read_varint(r))
        _offset_delta = zigzag_decode(read_varint(r))
        klen = zigzag_decode(read_varint(r))
        key = b"" if klen < 0 else r.take(klen)
        vlen = zigzag_decode(read_varint(r))
        value = b"" if vlen < 0 else r.take(vlen)
        hcount = zigzag_decode(read_varint(r))
        if hcount < 0 or hcount > 1024:
            raise ValueError("invalid header count %d" % hcount)
        headers = []
        for _ in range(hcount):
            hklen = zigzag_decode(read_varint(r))
            if hklen < 0:
                raise ValueError("null header key")
            hk = r.take(hklen)
            hvlen = zigzag_decode(read_varint(r))
            hv = b"" if hvlen < 0 else r.take(hvlen)
            headers.append((hk, hv))
        r.pos = end  # the record's own length is authoritative
        records.append({
            "key": key,
            "value": value,
            "timestamp": first_ts + ts_delta,
            "headers": headers,
        })
    return base, records, codec


class Partition:
    def __init__(self):
        self.next_offset = 0
        self.batches = []  # (base_offset, blob with the base patched in)


class GroupState:
    def __init__(self, group_id):
        self.group_id = group_id
        self.state = "Empty"  # Empty | PreparingRebalance | CompletingRebalance | Stable
        self.generation = 0
        self.protocol_type = None
        self.protocol_name = "single-partition"
        self.leader = None
        self.members = {}  # member_id -> metadata dict
        self.joined = set()
        self.assignments = {}
        self.committed = {}  # (topic, partition) -> offset
        self.join_members = []
        self.rebalance_deadline = 0.0


class Broker:
    def __init__(self, host, port, topic, facts_path, received_path,
                 produce_version_max, dump_path=None, compress_gzip=False,
                 tls_cert=None, tls_key=None, sasl_plain=None, seed_records=None,
                 partitions=1, drop_first_produce=False,
                 reject_txn_produce_once=False, drop_first_endtxn=False,
                 fence_txn_produce_once=False, hide_txn_apis=False):
        self.host = host
        self.port = port
        self.topic = topic
        self.facts_path = facts_path
        self.received_path = received_path
        self.produce_version_max = produce_version_max
        self.dump_path = dump_path
        # --compress-gzip: every batch accepted uncompressed is
        # REBUILT compressed (codec 1) before storage, so readers
        # receive gzip batches exactly like a real broker storing
        # compressed segments
        self.compress_gzip = compress_gzip
        self.sasl_plain = sasl_plain
        self.tls_context = None
        if tls_cert and tls_key:
            self.tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.tls_context.load_cert_chain(tls_cert, tls_key)
        self.lock = threading.RLock()
        self.group_cond = threading.Condition(threading.RLock())
        self.groups = {}
        self.next_member_id = 1
        if partitions < 1 or partitions > 1024:
            raise SystemExit("--partitions must be 1..1024")
        self.partitions = [Partition() for _ in range(partitions)]
        # pid -> {"pid", "epoch", "parts", "txn_id", "txn_state",
        #         "txn_parts", "open_batches"}
        self.producers = {}
        self.txn_ids = {}  # transactional_id -> pid (the fencing identity)
        self.next_producer_id = 1000
        self.drop_first_produce = drop_first_produce
        self.drop_response = False
        # C5b faults: the first transactional Produce is appended and then
        # answered with error 45 (the producer must abort and retry); the
        # first committed EndTxn is applied and its reply dropped (the
        # producer must repeat EndTxn with the same producer id/epoch).
        self.reject_txn_produce_once = reject_txn_produce_once
        self.drop_first_endtxn = drop_first_endtxn
        self.drop_endtxn_response = False
        self.fence_txn_produce_once = fence_txn_produce_once
        self.hide_txn_apis = hide_txn_apis
        if seed_records:
            by_partition = {}
            for item in seed_records:
                headers = []
                for pair in item.get("headers", []):
                    hk, hv = pair[0], pair[1]
                    headers.append((
                        hk.encode("utf-8") if isinstance(hk, str) else hk,
                        hv.encode("utf-8") if isinstance(hv, str) else hv,
                    ))
                part = int(item.get("partition", 0))
                if part < 0 or part >= len(self.partitions):
                    raise SystemExit("seed record partition %d out of range" % part)
                by_partition.setdefault(part, []).append({
                    "key": item.get("key", "").encode("utf-8")
                        if isinstance(item.get("key", ""), str)
                        else item.get("key", b""),
                    "value": item.get("value", "").encode("utf-8")
                        if isinstance(item.get("value", ""), str)
                        else item.get("value", b""),
                    "timestamp": item.get("timestamp", 0),
                    "headers": headers,
                })
            for part, records in sorted(by_partition.items()):
                self.partitions[part].batches.append(
                    (0, build_batch(records, 0, self.compress_gzip), "committed")
                )
                self.partitions[part].next_offset = len(records)
                self.fact("seed records=%d partition=%d" % (len(records), part))

    def fact(self, line):
        if self.facts_path:
            with self.lock, open(self.facts_path, "a") as fh:
                fh.write(line + "\n")
                fh.flush()

    def received(self, record):
        if self.received_path:
            key = record["key"].decode("utf-8", "replace")
            value = record["value"].decode("utf-8", "replace")
            with self.lock, open(self.received_path, "a") as fh:
                fh.write("%s\t%s\n" % (key, value))
                fh.flush()

    # -- individual APIs ---------------------------------------------------

    def api_versions(self, correlation):
        declared = [
            (API_PRODUCE, 3, self.produce_version_max),
            (API_FETCH, 4, 4),
            (API_LIST_OFFSETS, 1, 1),
            (API_METADATA, 1, 1),
            (API_API_VERSIONS, 0, 0),
            (API_INIT_PRODUCER_ID, 0, 0),
            (API_ADD_PARTITIONS_TO_TXN, 0, 0),
            (API_END_TXN, 0, 0),
            (API_OFFSET_COMMIT, 2, 2),
            (API_OFFSET_FETCH, 1, 1),
            (API_FIND_COORDINATOR, 0, 0),
            (API_JOIN_GROUP, 1, 1),
            (API_HEARTBEAT, 0, 0),
            (API_LEAVE_GROUP, 0, 0),
            (API_SYNC_GROUP, 0, 0),
        ]
        if self.hide_txn_apis:
            # C5b probe: an older broker that has idempotent producers
            # (InitProducerId) but not the transaction APIs.
            declared = [
                item for item in declared
                if item[0] not in (API_ADD_PARTITIONS_TO_TXN, API_END_TXN)
            ]
        body = w_i16(0) + w_i32(len(declared))
        for key, lo, hi in declared:
            body += w_i16(key) + w_i16(lo) + w_i16(hi)
        return body

    def metadata(self, correlation):
        body = w_i32(1)  # one broker
        body += w_i32(NODE_ID) + w_string(self.host) + w_i32(self.port)
        body += w_string(None)  # rack
        body += w_i32(NODE_ID)  # controller
        body += w_i32(1)  # one topic
        body += w_i16(0) + w_string(self.topic) + bytes([0])  # error, name, is_internal
        body += w_i32(len(self.partitions))
        for index in range(len(self.partitions)):
            body += w_i16(0) + w_i32(index) + w_i32(NODE_ID)  # error, index, leader
            body += w_i32(1) + w_i32(NODE_ID)  # replicas
            body += w_i32(1) + w_i32(NODE_ID)  # isr
        return body

    def list_offsets(self, correlation, reader):
        reader.i32()  # replica_id
        topics = reader.i32()
        body = w_i32(topics)
        for _ in range(topics):
            name = reader.string()
            body += w_string(name)
            parts = reader.i32()
            body += w_i32(parts)
            for _ in range(parts):
                index = reader.i32()
                timestamp = reader.i64()
                with self.lock:
                    if index < 0 or index >= len(self.partitions):
                        body += w_i32(index) + w_i16(3) + w_i64(timestamp) + w_i64(-1)
                        continue
                    part = self.partitions[index]
                    if timestamp == -2:  # earliest
                        offset = part.batches[0][0] if part.batches else 0
                    elif timestamp == -1:  # latest
                        offset = part.next_offset
                    else:
                        offset = timestamp
                body += w_i32(index) + w_i16(0) + w_i64(timestamp) + w_i64(offset)
        return body

    def init_producer_id(self, reader):
        transactional_id = reader.string()
        _timeout = reader.i32()
        with self.lock:
            if transactional_id is None:
                pid = self.next_producer_id
                self.next_producer_id += 1
                self.producers[pid] = {
                    "pid": pid, "epoch": 0, "parts": {}, "txn_id": None,
                    "txn_state": None, "txn_parts": set(), "open_batches": [],
                }
                self.fact("initproducer id=%d epoch=0" % pid)
                return w_i32(0) + w_i16(0) + w_i64(pid) + w_i16(0)
            pid = self.txn_ids.get(transactional_id)
            if pid is None:
                pid = self.next_producer_id
                self.next_producer_id += 1
                self.producers[pid] = {
                    "pid": pid, "epoch": 0, "parts": {},
                    "txn_id": transactional_id, "txn_state": None,
                    "txn_parts": set(), "open_batches": [],
                }
                self.txn_ids[transactional_id] = pid
                epoch = 0
            else:
                pstate = self.producers[pid]
                # A second InitProducerId for the same transactional id fences
                # the old epoch: any transaction it still has open is aborted
                # and its sequence space restarts with the new epoch.
                if pstate["txn_state"] == "open":
                    for index, base in pstate["open_batches"]:
                        self._set_batch_state(index, base, "aborted")
                    self.fact(
                        "txn aborted-by-fence txn=%s producer=%d epoch=%d"
                        % (transactional_id, pid, pstate["epoch"])
                    )
                pstate["epoch"] += 1
                pstate["parts"] = {}
                pstate["txn_state"] = None
                pstate["txn_parts"] = set()
                pstate["open_batches"] = []
                epoch = pstate["epoch"]
            self.fact(
                "initproducer-txn id=%d txn=%s epoch=%d" % (pid, transactional_id, epoch)
            )
            return w_i32(0) + w_i16(0) + w_i64(pid) + w_i16(epoch)

    def _set_batch_state(self, index, base, state):
        part = self.partitions[index]
        for i, (b, blob, _old) in enumerate(part.batches):
            if b == base:
                part.batches[i] = (b, blob, state)
                return
        raise ValueError("batch base %d not found on partition %d" % (base, index))

    def add_partitions_to_txn(self, reader):
        transactional_id = reader.string()
        pid = reader.i64()
        epoch = reader.i16()
        topics = reader.i32()
        results = []
        for _ in range(topics):
            name = reader.string()
            parts = reader.i32()
            entries = []
            for _ in range(parts):
                index = reader.i32()
                entries.append(index)
            results.append((name, entries))
        body = w_i32(0) + w_i32(len(results))
        with self.lock:
            pstate = self.producers.get(pid)
            for name, entries in results:
                body += w_string(name) + w_i32(len(entries))
                for index in entries:
                    error = 0
                    if (pstate is None or pstate["txn_id"] != transactional_id
                            or pstate["epoch"] != epoch):
                        error = 47
                    else:
                        if pstate["txn_state"] != "open":
                            pstate["txn_state"] = "open"
                            pstate["txn_parts"] = set()
                            pstate["open_batches"] = []
                        pstate["txn_parts"].add(index)
                    self.fact(
                        "addpartitions txn=%s producer=%d epoch=%d partition=%s[%d] error=%d"
                        % (transactional_id, pid, epoch, name, index, error)
                    )
                    body += w_i32(index) + w_i16(error)
        return body

    def end_txn(self, reader):
        transactional_id = reader.string()
        pid = reader.i64()
        epoch = reader.i16()
        committed = reader.u8()
        want = "committed" if committed else "aborted"
        with self.lock:
            pstate = self.producers.get(pid)
            if (pstate is None or pstate["txn_id"] != transactional_id
                    or pstate["epoch"] != epoch):
                error = 47
                self.fact(
                    "endtxn rejected txn=%s producer=%d epoch=%d committed=%s error=47"
                    % (transactional_id, pid, epoch, committed)
                )
            elif pstate["txn_state"] == "open":
                for index, base in pstate["open_batches"]:
                    self._set_batch_state(index, base, want)
                pstate["txn_state"] = want
                pstate["txn_parts"] = set()
                pstate["open_batches"] = []
                error = 0
                self.fact(
                    "endtxn txn=%s producer=%d epoch=%d committed=%d state=%s"
                    % (transactional_id, pid, epoch, committed, want)
                )
            elif pstate["txn_state"] == want:
                # repeating the same outcome is idempotent at the coordinator
                error = 0
                self.fact(
                    "endtxn repeated txn=%s producer=%d epoch=%d state=%s"
                    % (transactional_id, pid, epoch, want)
                )
            else:
                error = 48
                self.fact(
                    "endtxn rejected txn=%s producer=%d epoch=%d committed=%d state=%s error=48"
                    % (transactional_id, pid, epoch, committed, pstate["txn_state"])
                )
        if (error == 0 and committed and self.drop_first_endtxn
                and not self.drop_endtxn_response):
            self.drop_first_endtxn = False
            self.drop_endtxn_response = True
            self.fact("endtxn dropped-response txn=%s producer=%d" % (transactional_id, pid))
        return w_i32(0) + w_i16(error)

    @staticmethod
    def batch_producer(blob):
        pid = struct.unpack_from(">q", blob, 43)[0]
        epoch = struct.unpack_from(">h", blob, 51)[0]
        base_seq = struct.unpack_from(">i", blob, 53)[0]
        return pid, epoch, base_seq

    def produce(self, correlation, reader):
        transactional_id = reader.string()
        acks = reader.i16()
        _timeout = reader.i32()
        topics = reader.i32()
        responses = []
        for _ in range(topics):
            name = reader.string()
            parts = reader.i32()
            for _ in range(parts):
                index = reader.i32()
                blob = reader.bytes_field()
                base, records, codec = parse_batch(blob)  # raises on bad CRC/shape
                attrs = struct.unpack_from(">h", blob, 21)[0]
                # C5b: the transactional bit and the transactional_id field of
                # Produce v3 must agree; either one makes this a Kafka
                # transaction write that only EndTxn(commit) will expose.
                is_txn = transactional_id is not None or (attrs & 0x10) != 0
                if index < 0 or index >= len(self.partitions):
                    responses.append((name, index, 3, -1))
                    continue
                pid, epoch, base_seq = self.batch_producer(blob)
                if pid >= 0:
                    with self.lock:
                        pstate = self.producers.get(pid)
                        if pstate is None or pstate["epoch"] != epoch:
                            responses.append((name, index, 47, -1))
                            self.fact(
                                "produce rejected producer=%d epoch=%d error=47"
                                % (pid, epoch)
                            )
                            continue
                        if is_txn and self.fence_txn_produce_once:
                            # C5b fault: simulate another producer taking the
                            # transactional id over right now: the epoch moves
                            # and this (old-epoch) Produce is fenced with 47.
                            self.fence_txn_produce_once = False
                            old_epoch = pstate["epoch"]
                            pstate["epoch"] += 1
                            pstate["parts"] = {}
                            pstate["txn_state"] = None
                            pstate["txn_parts"] = set()
                            pstate["open_batches"] = []
                            self.fact(
                                "produce fenced-simulated producer=%d txn=%s epoch=%d new-epoch=%d error=47"
                                % (pid, transactional_id, old_epoch, pstate["epoch"])
                            )
                            responses.append((name, index, 47, -1))
                            continue
                        if is_txn:
                            if pstate["txn_id"] != transactional_id:
                                responses.append((name, index, 47, -1))
                                self.fact(
                                    "produce rejected txn-mismatch producer=%d txn=%s field=%s error=47"
                                    % (pid, pstate["txn_id"], transactional_id)
                                )
                                continue
                            if (pstate["txn_state"] != "open"
                                    or index not in pstate["txn_parts"]):
                                responses.append((name, index, 48, -1))
                                self.fact(
                                    "produce rejected producer=%d epoch=%d txn-state=%s error=48"
                                    % (pid, epoch, pstate["txn_state"])
                                )
                                continue
                        ps = pstate["parts"].setdefault(
                            index, {"next": 0, "hist": {}}
                        )
                        if base_seq in ps["hist"]:
                            dup_base, _dup_count = ps["hist"][base_seq]
                            self.fact(
                                "produce duplicate producer=%d epoch=%d seq=%d base=%d"
                                % (pid, epoch, base_seq, dup_base)
                            )
                            responses.append((name, index, 0, dup_base))
                            continue
                        if base_seq != ps["next"]:
                            responses.append((name, index, 45, -1))
                            self.fact(
                                "produce rejected producer=%d seq=%d expected=%d error=45"
                                % (pid, base_seq, ps["next"])
                            )
                            continue
                part = self.partitions[index]
                state = "open" if is_txn else "committed"
                with self.lock:
                    assigned = part.next_offset
                    if self.compress_gzip:
                        stored = build_compressed_batch(records, assigned)
                    else:
                        # the base offset is outside the CRC on purpose: the
                        # broker assigns it by rewriting eight bytes
                        stored = struct.pack(">q", assigned) + blob[8:]
                    part.batches.append((assigned, stored, state))
                    part.next_offset += len(records)
                    if pid >= 0:
                        pstate = self.producers[pid]
                        ps = pstate["parts"].setdefault(
                            index, {"next": 0, "hist": {}}
                        )
                        ps["hist"][base_seq] = (assigned, len(records))
                        ps["next"] = base_seq + len(records)
                        if is_txn:
                            pstate["open_batches"].append((index, assigned))
                if is_txn and self.reject_txn_produce_once:
                    # C5b fault: the batch was appended into the open
                    # transaction, then the broker answers error 45. The
                    # producer must not treat its data as committed.
                    self.reject_txn_produce_once = False
                    self.fact(
                        "produce rejected-after-append producer=%d epoch=%d seq=%d base=%d error=45"
                        % (pid, epoch, base_seq, assigned)
                    )
                    responses.append((name, index, 45, -1))
                    continue
                if self.drop_first_produce and acks != 0 and not self.drop_response:
                    self.drop_first_produce = False
                    self.drop_response = True
                    self.fact(
                        "produce dropped-response producer=%d seq=%d base=%d"
                        % (pid, base_seq, assigned)
                    )
                for record in records:
                    self.received(record)
                    if record.get("headers"):
                        rendered = ",".join(
                            "%s=%s" % (
                                hk.decode("utf-8", "replace"),
                                hv.decode("utf-8", "replace"),
                            )
                            for hk, hv in record["headers"]
                        )
                        self.fact(
                            "headers key=%s value=%s headers=%s"
                            % (
                                record["key"].decode("utf-8", "replace"),
                                record["value"].decode("utf-8", "replace"),
                                rendered,
                            )
                        )
                self.fact(
                    "produce topic=%s partition=%d acks=%d records=%d base=%d "
                    "crc=ok codec=%s stored=%s txn=%s state=%s"
                    % (name, index, acks, len(records), assigned,
                       "gzip" if codec == 1 else "none",
                       "gzip" if self.compress_gzip else "none",
                       transactional_id if transactional_id is not None else "-",
                       state)
                )
                responses.append((name, index, 0, assigned))
        if acks == 0:
            return None
        # group by topic (there is exactly one in this fixture)
        grouped = {}
        for name, index, error, base in responses:
            grouped.setdefault(name, []).append((index, error, base))
        body = w_i32(len(grouped))
        for name, parts in grouped.items():
            body += w_string(name) + w_i32(len(parts))
            for index, error, base in parts:
                body += w_i32(index) + w_i16(error) + w_i64(base) + w_i64(-1)
        body += w_i32(0)  # throttle
        return body

    def fetch(self, correlation, reader):
        reader.i32()  # replica_id
        reader.i32()  # max_wait_ms
        reader.i32()  # min_bytes
        reader.i32()  # max_bytes
        isolation = reader.u8()  # isolation_level (C5b)
        topics = reader.i32()
        body = w_i32(0)  # throttle
        body += w_i32(topics)
        for _ in range(topics):
            name = reader.string()
            body += w_string(name)
            parts = reader.i32()
            body += w_i32(parts)
            for _ in range(parts):
                index = reader.i32()
                fetch_offset = reader.i64()
                reader.i32()  # partition_max_bytes
                with self.lock:
                    if index < 0 or index >= len(self.partitions):
                        body += w_i32(index) + w_i16(3) + w_i64(-1) + w_i64(-1)
                        body += w_i32(-1)
                        body += w_bytes(b"")
                        continue
                    part = self.partitions[index]
                    hw = part.next_offset
                    # isolation_level=1 (read_committed): only batches whose
                    # Kafka transaction committed; 0 returns every batch,
                    # including aborted and still-open ones.
                    served = b"".join(
                        blob for base, blob, state in part.batches
                        if base >= fetch_offset
                        and (isolation == 0 or state == "committed")
                    )
                body += w_i32(index) + w_i16(0) + w_i64(hw) + w_i64(hw)
                body += w_i32(-1)  # aborted_transactions: null
                body += w_bytes(served)
        return body

    # -- consumer groups ---------------------------------------------------

    def _group(self, group_id):
        group = self.groups.get(group_id)
        if group is None:
            group = GroupState(group_id)
            self.groups[group_id] = group
        return group

    def _start_rebalance(self, group):
        group.state = "PreparingRebalance"
        group.joined = set()
        group.assignments = {}
        now = time.monotonic()
        timeouts = [m["rebalance_timeout_ms"] for m in group.members.values()] or [10000]
        group.rebalance_deadline = now + max(timeouts) / 1000.0
        self.group_cond.notify_all()

    def _maybe_complete_join(self, group):
        active = set(group.members)
        if (group.state == "PreparingRebalance" and active
                and group.joined >= active):
            group.generation += 1
            group.state = "CompletingRebalance"
            group.leader = min(active)
            group.assignments = {}
            group.join_members = [
                (mid, group.members[mid]["metadata"]) for mid in sorted(active)
            ]
            self.group_cond.notify_all()
            return True
        return False

    def _expire_group(self, group, now):
        dead = [
            mid for mid, member in group.members.items()
            if now - member["last_heartbeat"] >= member["session_timeout_ms"] / 1000.0
        ]
        if not dead:
            return
        for mid in dead:
            del group.members[mid]
            group.joined.discard(mid)
        if not group.members:
            group.state = "Empty"
            group.joined = set()
            group.assignments = {}
            group.leader = None
            group.protocol_type = None
            group.protocol_name = "single-partition"
        elif group.state == "Stable" or (
                group.state == "CompletingRebalance" and group.leader in dead):
            self._start_rebalance(group)
        elif group.state == "PreparingRebalance":
            self._maybe_complete_join(group)
        self.group_cond.notify_all()

    def join_group(self, correlation, reader):
        group_id = reader.string()
        session_timeout = reader.i32()
        rebalance_timeout = reader.i32()
        request_member_id = reader.string()
        protocol_type = reader.string()
        protocol_count = reader.i32()
        protocols = []
        for _ in range(protocol_count):
            pname = reader.string()
            pmeta = reader.bytes_field()
            protocols.append((pname, pmeta))
        with self.group_cond:
            group = self._group(group_id)
            now = time.monotonic()
            self._expire_group(group, now)
            # A new join during the sync phase waits for the current
            # generation to become stable, then starts a fresh rebalance.
            while group.state == "CompletingRebalance":
                self._expire_group(group, time.monotonic())
                if group.state != "CompletingRebalance":
                    break
                self.group_cond.wait(0.1)
            if group.protocol_type is None:
                group.protocol_type = protocol_type
            elif group.protocol_type != protocol_type:
                self.fact(
                    "joingroup_rejected group=%s reason=protocol_type"
                    % group_id
                )
                return (w_i16(23) + w_i32(-1) + w_string("")
                        + w_string("") + w_string("") + w_i32(0))
            protocol_name = protocols[0][0] if protocols else ""
            metadata = protocols[0][1] if protocols else b""
            member_id = request_member_id
            if member_id == "":
                member_id = "m%d" % self.next_member_id
                self.next_member_id += 1
            elif member_id not in group.members:
                self.fact(
                    "joingroup_rejected group=%s member=%s reason=unknown"
                    % (group_id, member_id)
                )
                return (w_i16(25) + w_i32(-1) + w_string("")
                        + w_string("") + w_string("") + w_i32(0))
            group.members[member_id] = {
                "session_timeout_ms": session_timeout,
                "rebalance_timeout_ms": rebalance_timeout,
                "protocol_name": protocol_name,
                "metadata": metadata,
                "last_heartbeat": now,
            }
            group.protocol_name = protocol_name
            if group.state in ("Empty", "Stable"):
                self._start_rebalance(group)
            elif group.state == "PreparingRebalance":
                group.rebalance_deadline = max(
                    group.rebalance_deadline,
                    now + rebalance_timeout / 1000.0,
                )
            group.joined.add(member_id)
            self._maybe_complete_join(group)
            while True:
                now = time.monotonic()
                member = group.members.get(member_id)
                if member is None:
                    return (w_i16(25) + w_i32(-1) + w_string("")
                            + w_string("") + w_string("") + w_i32(0))
                member["last_heartbeat"] = now
                self._expire_group(group, now)
                if member_id not in group.members:
                    return (w_i16(25) + w_i32(-1) + w_string("")
                            + w_string("") + w_string("") + w_i32(0))
                if group.state == "CompletingRebalance" and member_id in group.joined:
                    break
                if group.state == "Stable":
                    self._start_rebalance(group)
                    group.joined.add(member_id)
                if group.state == "PreparingRebalance":
                    if self._maybe_complete_join(group):
                        break
                    remaining = group.rebalance_deadline - now
                    if remaining <= 0:
                        for mid in list(group.members):
                            if mid not in group.joined:
                                del group.members[mid]
                                group.joined.discard(mid)
                        if self._maybe_complete_join(group):
                            break
                        if not group.members:
                            group.state = "Empty"
                            group.joined = set()
                            return (w_i16(25) + w_i32(-1) + w_string("")
                                    + w_string("") + w_string("") + w_i32(0))
                    self.group_cond.wait(max(0.02, min(max(remaining, 0.02), 0.2)))
                else:
                    self.group_cond.wait(0.05)
            generation = group.generation
            leader = group.leader
            members_snapshot = list(group.join_members)
            pname = group.protocol_name
            body = (w_i16(0) + w_i32(generation) + w_string(pname)
                    + w_string(leader) + w_string(member_id)
                    + w_i32(len(members_snapshot)))
            for mid, meta in members_snapshot:
                body += w_string(mid) + w_bytes(meta)
            self.fact(
                "joingroup group=%s member=%s generation=%d leader=%s members=%d protocol=%s"
                % (group_id, member_id, generation, leader,
                   len(members_snapshot), pname)
            )
            return body

    def sync_group(self, correlation, reader):
        group_id = reader.string()
        generation = reader.i32()
        member_id = reader.string()
        count = reader.i32()
        assignments = {}
        for _ in range(count):
            mid = reader.string()
            assignments[mid] = reader.bytes_field()
        with self.group_cond:
            group = self.groups.get(group_id)
            assignment = b""
            error = 0
            if group is None:
                error = 25
            else:
                now = time.monotonic()
                self._expire_group(group, now)
                if member_id not in group.members:
                    error = 25
                elif generation != group.generation:
                    error = 22
                elif group.state == "PreparingRebalance":
                    error = 27
                elif group.leader == member_id:
                    group.assignments = assignments
                    group.state = "Stable"
                    self.group_cond.notify_all()
                    assignment = group.assignments.get(member_id, b"")
                else:
                    while (group.state == "CompletingRebalance"
                           and group.generation == generation
                           and member_id in group.members):
                        now = time.monotonic()
                        group.members[member_id]["last_heartbeat"] = now
                        self._expire_group(group, now)
                        if member_id not in group.members:
                            break
                        if group.generation != generation:
                            break
                        if group.state != "CompletingRebalance":
                            break
                        deadline = group.rebalance_deadline
                        if now >= deadline:
                            break
                        self.group_cond.wait(0.05)
                    if member_id not in group.members:
                        error = 25
                    elif group.generation != generation:
                        error = 22
                    elif group.state != "Stable":
                        error = 27
                    else:
                        assignment = group.assignments.get(member_id, b"")
            self.fact(
                "syncgroup group=%s member=%s generation=%d error=%d assignments=%d"
                % (group_id, member_id, generation, error, len(assignments))
            )
            return w_i16(error) + w_bytes(assignment)

    def heartbeat(self, correlation, reader):
        group_id = reader.string()
        generation = reader.i32()
        member_id = reader.string()
        with self.group_cond:
            group = self.groups.get(group_id)
            error = 0
            if group is None:
                error = 25
            else:
                now = time.monotonic()
                member = group.members.get(member_id)
                if member is None:
                    error = 25
                else:
                    member["last_heartbeat"] = now
                    self._expire_group(group, now)
                    if member_id not in group.members:
                        error = 25
                    elif generation != group.generation:
                        error = 22
                    elif group.state != "Stable":
                        error = 27
            self.fact(
                "heartbeat group=%s member=%s generation=%d error=%d"
                % (group_id, member_id, generation, error)
            )
            return w_i16(error)

    def leave_group(self, correlation, reader):
        group_id = reader.string()
        member_id = reader.string()
        with self.group_cond:
            group = self.groups.get(group_id)
            error = 0
            if group is None or member_id not in group.members:
                error = 25
            else:
                del group.members[member_id]
                group.joined.discard(member_id)
                if group.members:
                    self._start_rebalance(group)
                else:
                    group.state = "Empty"
                    group.leader = None
                    group.assignments = {}
                    group.joined = set()
            self.fact(
                "leavegroup group=%s member=%s error=%d"
                % (group_id, member_id, error)
            )
            return w_i16(error)

    def find_coordinator(self, correlation, reader):
        group_id = reader.string()
        self.fact("findcoordinator group=%s" % group_id)
        return w_i16(0) + w_i32(NODE_ID) + w_string(self.host) + w_i32(self.port)

    def offset_fetch(self, correlation, reader):
        group_id = reader.string()
        topic_count = reader.i32()
        requested = []
        for _ in range(topic_count):
            name = reader.string()
            part_count = reader.i32()
            parts = [reader.i32() for _ in range(part_count)]
            requested.append((name, parts))
        with self.group_cond:
            group = self.groups.get(group_id)
            body = w_i32(len(requested))
            for name, parts in requested:
                body += w_string(name) + w_i32(len(parts))
                for part in parts:
                    offset = -1
                    if group is not None:
                        offset = group.committed.get((name, part), -1)
                    body += w_i32(part) + w_i64(offset) + w_string("") + w_i16(0)
                    self.fact(
                        "offsetfetch group=%s topic=%s partition=%d offset=%d"
                        % (group_id, name, part, offset)
                    )
            return body

    def offset_commit(self, correlation, reader):
        group_id = reader.string()
        generation = reader.i32()
        member_id = reader.string()
        _retention = reader.i64()
        topic_count = reader.i32()
        requested = []
        for _ in range(topic_count):
            name = reader.string()
            part_count = reader.i32()
            parts = []
            for _ in range(part_count):
                index = reader.i32()
                offset = reader.i64()
                metadata = reader.string()
                parts.append((index, offset, metadata))
            requested.append((name, parts))
        with self.group_cond:
            group = self.groups.get(group_id)
            if group is None or member_id not in group.members:
                error = 25
            elif generation != group.generation:
                error = 22
            else:
                error = 0
                for name, parts in requested:
                    for index, offset, _metadata in parts:
                        group.committed[(name, index)] = offset
        body = w_i32(len(requested))
        for name, parts in requested:
            body += w_string(name) + w_i32(len(parts))
            for index, offset, _metadata in parts:
                body += w_i32(index) + w_i16(error)
                self.fact(
                    "offsetcommit group=%s member=%s generation=%d topic=%s partition=%d offset=%d error=%d"
                    % (group_id, member_id, generation, name, index, offset, error)
                )
        return body

    # -- the loop ----------------------------------------------------------

    def handle(self, conn):
        try:
            if self.tls_context is not None:
                self.fact("tls handshake=ok")
            authenticated = self.sasl_plain is None
            while True:
                frame = read_frame(conn)
                if self.dump_path:
                    # development-time evidence: every raw request frame,
                    # size-prefixed, for a third-party decoder to parse
                    with self.lock, open(self.dump_path, "ab") as fh:
                        fh.write(struct.pack(">i", len(frame)) + frame)
                reader = Reader(frame)
                api_key = reader.i16()
                api_version = reader.i16()
                correlation = reader.i32()
                client_id = reader.string()
                if not authenticated:
                    if api_key != API_SASL_HANDSHAKE:
                        self.fact("sasl required before api_key=%d" % api_key)
                        return
                    mechanism = reader.string()
                    self.fact("sasl_handshake mechanism=%s" % mechanism)
                    if mechanism != "PLAIN":
                        body = w_i16(33) + w_i32(1) + w_string("PLAIN")
                        conn.sendall(
                            w_i32(4 + len(body)) + w_i32(correlation) + body
                        )
                        return
                    body = w_i16(0) + w_i32(1) + w_string("PLAIN")
                    conn.sendall(
                        w_i32(4 + len(body)) + w_i32(correlation) + body
                    )
                    token = read_frame(conn)
                    parts = token.split(b"\x00")
                    if len(parts) != 3:
                        self.fact("sasl_auth_failed malformed token")
                        return
                    _authzid, authcid, password = parts
                    user = authcid.decode("utf-8", "replace")
                    secret = password.decode("utf-8", "replace")
                    expected_user, expected_password = self.sasl_plain
                    if user == expected_user and secret == expected_password:
                        self.fact("sasl_auth user=%s" % user)
                        conn.sendall(b"\x00\x00\x00\x00")
                        authenticated = True
                        continue
                    self.fact("sasl_auth_failed user=%s" % user)
                    return
                if api_key == API_API_VERSIONS:
                    self.fact("apiversions client_id=%s" % client_id)
                    body = self.api_versions(correlation)
                elif api_key == API_METADATA:
                    reader.i32()  # topics array count
                    topic = reader.string()
                    self.fact("metadata topic=%s" % topic)
                    body = self.metadata(correlation)
                elif api_key == API_LIST_OFFSETS:
                    body = self.list_offsets(correlation, reader)
                elif api_key == API_INIT_PRODUCER_ID:
                    body = self.init_producer_id(reader)
                elif api_key == API_ADD_PARTITIONS_TO_TXN:
                    body = self.add_partitions_to_txn(reader)
                elif api_key == API_END_TXN:
                    body = self.end_txn(reader)
                    if self.drop_endtxn_response:
                        self.drop_endtxn_response = False
                        try:
                            conn.close()
                        except OSError:
                            pass
                        return
                elif api_key == API_PRODUCE:
                    body = self.produce(correlation, reader)
                    if body is None:
                        continue
                    if self.drop_response:
                        self.drop_response = False
                        try:
                            conn.close()
                        except OSError:
                            pass
                        return
                elif api_key == API_FETCH:
                    body = self.fetch(correlation, reader)
                elif api_key == API_FIND_COORDINATOR:
                    body = self.find_coordinator(correlation, reader)
                elif api_key == API_JOIN_GROUP:
                    body = self.join_group(correlation, reader)
                elif api_key == API_SYNC_GROUP:
                    body = self.sync_group(correlation, reader)
                elif api_key == API_HEARTBEAT:
                    body = self.heartbeat(correlation, reader)
                elif api_key == API_LEAVE_GROUP:
                    body = self.leave_group(correlation, reader)
                elif api_key == API_OFFSET_FETCH:
                    body = self.offset_fetch(correlation, reader)
                elif api_key == API_OFFSET_COMMIT:
                    body = self.offset_commit(correlation, reader)
                else:
                    raise ValueError("unexpected api key %d" % api_key)
                conn.sendall(w_i32(4 + len(body)) + w_i32(correlation) + body)
        except (ConnectionError, OSError) as e:
            # A client closing its connection is normal (acks=0 has no
            # response). Keep only genuine wire errors in the facts.
            if str(e) not in ("closed", "closed mid-frame"):
                self.fact("error %s" % e)
            try:
                conn.close()
            except OSError:
                pass
            return
        except ValueError as e:
            self.fact("error %s" % e)
            try:
                conn.close()
            except OSError:
                pass
            return

    def serve(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen(8)
        print("kafka test broker listening on %s:%d" % (self.host, self.port),
              flush=True)
        while True:
            conn, _ = listener.accept()
            if self.tls_context is not None:
                try:
                    conn = self.tls_context.wrap_socket(conn, server_side=True)
                except (ssl.SSLError, OSError):
                    conn.close()
                    continue
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", required=True, help="host:port")
    ap.add_argument("--topic", required=True)
    ap.add_argument("--facts", default=None)
    ap.add_argument("--received", default=None)
    ap.add_argument("--produce-version-max", type=int, default=3)
    ap.add_argument("--dump", default=None, help="append raw request frames here")
    ap.add_argument("--compress-gzip", action="store_true",
                    help="rebuild every stored batch with gzip codec 1")
    ap.add_argument("--tls-cert", default=None)
    ap.add_argument("--tls-key", default=None)
    ap.add_argument("--sasl-plain", default=None,
                    help="require SASL/PLAIN with USER:PASSWORD")
    ap.add_argument("--seed-json", default=None,
                    help="JSON list of records seeded into partitions (item.partition, default 0)")
    ap.add_argument("--partitions", type=int, default=1,
                    help="number of partitions the topic advertises (default 1)")
    ap.add_argument("--drop-first-produce-response", action="store_true",
                    help="append the first Produce batch then close without replying")
    ap.add_argument("--reject-txn-produce-once", action="store_true",
                    help="append the first transactional batch, then answer error 45 (abort retry)")
    ap.add_argument("--drop-first-endtxn-response", action="store_true",
                    help="apply the first committed EndTxn, then close without replying")
    ap.add_argument("--fence-txn-produce-once", action="store_true",
                    help="bump the transactional producer's epoch and answer the first Produce with 47")
    ap.add_argument("--hide-txn-apis", action="store_true",
                    help="do not advertise AddPartitionsToTxn/EndTxn in ApiVersions")
    args = ap.parse_args()
    sasl_plain = None
    if args.sasl_plain:
        sasl_plain = tuple(args.sasl_plain.split(":", 1))
        if len(sasl_plain) != 2:
            raise SystemExit("--sasl-plain expects user:password")
    seed_records = None
    if args.seed_json:
        with open(args.seed_json) as fh:
            seed_records = json.load(fh)
    host, port = args.listen.rsplit(":", 1)
    Broker(host, int(port), args.topic, args.facts, args.received,
           args.produce_version_max, args.dump,
           args.compress_gzip, args.tls_cert, args.tls_key,
           sasl_plain, seed_records, args.partitions,
           args.drop_first_produce_response, args.reject_txn_produce_once,
           args.drop_first_endtxn_response, args.fence_txn_produce_once,
           args.hide_txn_apis).serve()


if __name__ == "__main__":
    sys.exit(main())
