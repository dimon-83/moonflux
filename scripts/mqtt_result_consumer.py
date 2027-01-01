#!/usr/bin/env python3
"""A minimal MQTT 3.1.1 subscriber — the Result Bus gate's external consumer.

This is the *outside* notification system's durable consumer role, deliberately
not a moonflux library and not a mirror of the moonflux MQTT client: it speaks
MQTT 3.1.1 straight from the specification (CONNECT/CONNACK, SUBSCRIBE/SUBACK,
inbound PUBLISH with PUBACK for QoS 1, PINGREQ/PINGRESP, DISCONNECT), parses
the JSON payload as an opaque event object, dedupes by `event_id`, and records
what it received. Same spirit as scripts/mqtt_test_broker.py: the gate's
assertions come from an independent second implementation.

What it does:
  * CONNECT with clean session=1 (a stub; a production consumer should own a
    persistent session, see docs/result-bus.md §10);
  * SUBSCRIBE to one or more topic filters at QoS 1 (repeatable --topic);
  * for every inbound PUBLISH: read the wire qos/retain/dup flags, PUBACK a
    QoS 1 message (before processing, so the broker does not retransmit while
    we work), decode the payload as UTF-8, parse it as JSON, and take the
    string `event_id` as the dedupe key;
  * dedupe by `event_id` across the whole run. `--seen FILE` persists the set
    (one event_id per line) so a restarted stub demonstrates that dedupe is
    external state, not a property of the broker or of moonflux;
  * append one NDJSON line per PUBLISH to `--out FILE`:
      {"topic":..., "qos":..., "retain":..., "dup":..., "event_id":...,
       "duplicate": false, "payload": <parsed object>, "raw": "<payload text>"}
    Duplicates are still recorded (with `"duplicate": true`) so a gate can see
    exactly what arrived; `raw` is the payload text verbatim, so the gate can
    compare it byte-for-byte against the result log. Malformed payloads are
    recorded with `"malformed": true`, `event_id: null`, `payload: null`;
  * rewrite `--facts FILE` (JSON, atomically) after every message with the
    message/duplicate/malformed counters and per-topic counts;
  * write `--ready-file FILE` once the SUBACK is in, so a gate can tell
    "subscribed" from "waiting for the first publish";
  * exit 0 after `--max-events N` accepted (non-duplicate) events or after
    `--duration MS` / `--duration-ms MS` milliseconds, and on SIGTERM/SIGINT (flushing everything
    and sending DISCONNECT); exit 2 on connection/protocol errors.

Usage:
  mqtt_result_consumer.py --listen 127.0.0.1:19811 \\
      --topic 'moonflux/v1/results/prod/#' \\
      --out received.ndjson [--facts facts.json] [--seen seen.txt] \\
      [--ready-file ready.txt] [--client-id result-consumer] \\
      [--max-events N] [--duration MS] [--connect-timeout-ms MS] \\
      [--username U] [--password P]

Address selection: `--listen host:port` is the canonical form (same spelling
as scripts/mqtt_test_broker.py). `--host HOST --port PORT` is accepted as an
equivalent alternative for callers that keep the two apart.

Exit codes: 0 clean bound/signal exit, 2 connection or protocol failure,
argparse errors exit 2 as well. Nothing here is a moonflux dependency.
"""
import argparse
import json
import os
import select
import signal
import socket
import struct
import sys
import time

TYPE_CONNECT = 1
TYPE_CONNACK = 2
TYPE_PUBLISH = 3
TYPE_PUBACK = 4
TYPE_SUBSCRIBE = 8
TYPE_SUBACK = 9
TYPE_PINGREQ = 12
TYPE_PINGRESP = 13
TYPE_DISCONNECT = 14

KEEPALIVE_S = 30
PING_EVERY_S = 10.0
SELECT_STEP_S = 0.2

EXIT_OK = 0
EXIT_CONN = 2


def encode_remaining_length(n):
    out = bytearray()
    while True:
        digit = n % 128
        n //= 128
        if n:
            digit |= 0x80
        out.append(digit)
        if not n:
            return bytes(out)


def packet(type_flags, body):
    return bytes([type_flags]) + encode_remaining_length(len(body)) + body


def mqtt_string(text):
    raw = text.encode("utf-8")
    return struct.pack(">H", len(raw)) + raw


def read_mqtt_string(buf, at):
    if at + 2 > len(buf):
        raise ValueError("truncated mqtt string length")
    length = struct.unpack(">H", buf[at : at + 2])[0]
    end = at + 2 + length
    if end > len(buf):
        raise ValueError("truncated mqtt string")
    return buf[at + 2 : end].decode("utf-8", "replace"), end


class Conn:
    """Buffered MQTT framing over one blocking-ish socket with select waits."""

    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()

    def send(self, data):
        self.sock.sendall(data)

    def _try_parse(self):
        if len(self.buf) < 2:
            return None
        multiplier = 1
        remaining = 0
        idx = 1
        while True:
            if idx >= len(self.buf):
                return None
            digit = self.buf[idx]
            remaining += (digit & 0x7F) * multiplier
            multiplier *= 128
            idx += 1
            if not digit & 0x80:
                break
            if idx > 5:
                raise ValueError("malformed remaining length")
        end = idx + remaining
        if len(self.buf) < end:
            return None
        first = self.buf[0]
        body = bytes(self.buf[idx:end])
        del self.buf[:end]
        return first, body

    def read_packet(self, stop_at):
        """Next control packet, or None when stop_at (monotonic) passes."""
        while True:
            parsed = self._try_parse()
            if parsed is not None:
                return parsed
            if stop_at is not None and time.monotonic() >= stop_at:
                return None
            wait = SELECT_STEP_S
            if stop_at is not None:
                wait = max(0.0, min(wait, stop_at - time.monotonic()))
            try:
                ready, _, _ = select.select([self.sock], [], [], wait)
            except InterruptedError:
                continue
            except (OSError, ValueError):
                ready = [self.sock]
            if not ready:
                continue
            try:
                chunk = self.sock.recv(65536)
            except (BlockingIOError, InterruptedError):
                continue
            if not chunk:
                raise ConnectionError("broker closed the connection")
            self.buf += chunk


class Consumer:
    def __init__(self, args):
        self.args = args
        self.messages = 0
        self.accepted = 0
        self.duplicates = 0
        self.malformed = 0
        self.qos_counts = {"0": 0, "1": 0}
        self.retain_counts = {"0": 0, "1": 0}
        self.per_topic = {}
        self.seen = set()
        self.stop = False
        self.out = None
        self.started = time.monotonic()

        if args.seen:
            try:
                with open(args.seen, "r", encoding="utf-8") as fh:
                    for line in fh:
                        line = line.strip()
                        if line:
                            self.seen.add(line)
            except FileNotFoundError:
                pass

    # -- files -----------------------------------------------------------
    def open_out(self):
        self.out = open(self.args.out, "a", encoding="utf-8")

    def flush_out(self):
        if self.out is not None:
            self.out.flush()

    def write_facts(self):
        if not self.args.facts:
            return
        facts = {
            "messages": self.messages,
            "accepted": self.accepted,
            "duplicates": self.duplicates,
            "malformed": self.malformed,
            "seen": len(self.seen),
            "qos": self.qos_counts,
            "retain": self.retain_counts,
            "topics": self.per_topic,
        }
        tmp = self.args.facts + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(facts, fh, ensure_ascii=False, sort_keys=True)
            fh.write("\n")
            fh.flush()
        # replace() is atomic on the same filesystem, so a polling gate never
        # reads a half-written facts document.
        os.replace(tmp, self.args.facts)

    def mark_ready(self):
        if not self.args.ready_file:
            return
        with open(self.args.ready_file, "w", encoding="utf-8") as fh:
            fh.write("ready\n")
            fh.flush()

    # -- mqtt ------------------------------------------------------------
    def connect(self):
        host, port = self.args.host, self.args.port
        sock = socket.create_connection((host, port), timeout=self.args.connect_timeout_ms / 1000.0)
        sock.setblocking(False)
        self.conn = Conn(sock)
        self.sock = sock
        flags = 0x02  # clean session
        if self.args.username is not None:
            flags |= 0x80
        if self.args.password is not None:
            flags |= 0x40
        body = (
            mqtt_string("MQTT")
            + bytes([4, flags])
            + struct.pack(">H", KEEPALIVE_S)
            + mqtt_string(self.args.client_id)
        )
        if self.args.username is not None:
            body += mqtt_string(self.args.username)
        if self.args.password is not None:
            body += mqtt_string(self.args.password)
        self.conn.send(packet(TYPE_CONNECT << 4, body))
        deadline = time.monotonic() + self.args.connect_timeout_ms / 1000.0
        got = self.conn.read_packet(deadline)
        if got is None:
            raise ConnectionError("no CONNACK before connect timeout")
        type_flags, payload = got
        if type_flags >> 4 != TYPE_CONNACK or len(payload) < 2:
            raise ConnectionError("expected CONNACK, got packet type %d" % (type_flags >> 4))
        if payload[1] != 0:
            raise ConnectionError("CONNACK refused rc=%d" % payload[1])

    def subscribe(self):
        body = struct.pack(">H", 1)
        for topic in self.args.topic:
            body += mqtt_string(topic) + bytes([1])  # requested QoS 1
        self.conn.send(packet((TYPE_SUBSCRIBE << 4) | 0x02, body))
        deadline = time.monotonic() + self.args.connect_timeout_ms / 1000.0
        got = self.conn.read_packet(deadline)
        if got is None:
            raise ConnectionError("no SUBACK before timeout")
        type_flags, payload = got
        if type_flags >> 4 != TYPE_SUBACK:
            raise ConnectionError("expected SUBACK, got packet type %d" % (type_flags >> 4))
        if len(payload) < 3 or payload[0:2] != struct.pack(">H", 1):
            raise ConnectionError("SUBACK does not acknowledge packet id 1")
        granted = list(payload[2:])
        if len(granted) != len(self.args.topic):
            raise ConnectionError("SUBACK granted %d filters for %d requested" % (len(granted), len(self.args.topic)))
        if any(q != 1 for q in granted):
            raise ConnectionError("broker did not grant QoS 1 (granted=%r)" % (granted,))

    def handle_publish(self, type_flags, body):
        qos = (type_flags >> 1) & 0x03
        retain = type_flags & 0x01
        dup = 1 if type_flags & 0x08 else 0
        topic, at = read_mqtt_string(body, 0)
        packet_id = None
        if qos > 0:
            if at + 2 > len(body):
                raise ValueError("truncated PUBLISH packet id")
            packet_id = body[at : at + 2]
            at += 2
        if qos == 1:
            # PUBACK before processing: the broker must not retransmit while we
            # parse/write. At-least-once still holds because a crash between
            # PUBACK and the out write leaves the consumer to replay history.
            self.conn.send(packet(TYPE_PUBACK << 4, packet_id))
        elif qos == 2:
            # We only subscribe at QoS 1; a broker that delivers QoS 2 is not
            # speaking the granted session. Fail loudly rather than mis-ack.
            raise ValueError("received QoS 2 PUBLISH after granting QoS 1")
        raw_bytes = body[at:]
        try:
            raw = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            raw = raw_bytes.decode("utf-8", "replace")
        self.messages += 1
        self.qos_counts[str(qos)] = self.qos_counts.get(str(qos), 0) + 1
        self.retain_counts["1" if retain else "0"] += 1
        self.per_topic[topic] = self.per_topic.get(topic, 0) + 1

        event = None
        event_id = None
        malformed = False
        try:
            event = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            malformed = True
        if not malformed:
            if not isinstance(event, dict) or not isinstance(event.get("event_id"), str) or not event["event_id"]:
                malformed = True
                event_id = None
            else:
                event_id = event["event_id"]

        duplicate = False
        if not malformed:
            if event_id in self.seen:
                duplicate = True
                self.duplicates += 1
            else:
                self.seen.add(event_id)
                self.accepted += 1
        else:
            self.malformed += 1

        if not duplicate and not malformed and self.args.seen:
            with open(self.args.seen, "a", encoding="utf-8") as fh:
                fh.write(event_id + "\n")
                fh.flush()

        line = {
            "topic": topic,
            "qos": qos,
            "retain": 1 if retain else 0,
            "dup": dup,
            "event_id": event_id,
            "duplicate": duplicate,
            "malformed": malformed,
            "payload": event if not malformed else None,
            "raw": raw,
        }
        self.out.write(json.dumps(line, ensure_ascii=False) + "\n")
        self.flush_out()
        self.write_facts()
        sys.stderr.write(
            "recv topic=%s event_id=%s qos=%d retain=%d duplicate=%s malformed=%s\n"
            % (topic, event_id, qos, 1 if retain else 0, duplicate, malformed)
        )
        sys.stderr.flush()

    def run(self):
        self.open_out()
        self.connect()
        self.subscribe()
        self.write_facts()
        self.mark_ready()

        deadline = None
        if self.args.duration_ms is not None and self.args.duration_ms > 0:
            deadline = self.started + self.args.duration_ms / 1000.0
        last_send = time.monotonic()
        exit_code = EXIT_OK
        try:
            while not self.stop:
                if self.args.max_events and self.accepted >= self.args.max_events:
                    break
                stop_at = None
                if deadline is not None:
                    stop_at = deadline
                now = time.monotonic()
                if now - last_send >= PING_EVERY_S:
                    self.conn.send(packet(TYPE_PINGREQ << 4, b""))
                    last_send = now
                got = self.conn.read_packet(stop_at)
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    break
                if got is None:
                    continue
                type_flags, body = got
                kind = type_flags >> 4
                if kind == TYPE_PUBLISH:
                    self.handle_publish(type_flags, body)
                elif kind == TYPE_PINGRESP:
                    last_send = now
                elif kind == TYPE_PUBACK:
                    pass
                # ignore anything else (server must not send DISCONNECT in
                # MQTT 3.1.1; tolerate it defensively)
        except ConnectionError as exc:
            sys.stderr.write("consumer: connection error: %s\n" % exc)
            exit_code = EXIT_CONN
        except (ValueError, OSError, struct.error) as exc:
            sys.stderr.write("consumer: protocol error: %s\n" % exc)
            exit_code = EXIT_CONN
        finally:
            try:
                self.conn.send(packet(TYPE_DISCONNECT << 4, b""))
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
            self.flush_out()
            self.write_facts()
            if self.out is not None:
                self.out.close()
            sys.stderr.write(
                "consumer done messages=%d accepted=%d duplicates=%d malformed=%d\n"
                % (self.messages, self.accepted, self.duplicates, self.malformed)
            )
            sys.stderr.flush()
        return exit_code


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Minimal stdlib MQTT 3.1.1 result consumer (Result Bus stub)",
    )
    ap.add_argument("--listen", default=None, help="broker host:port (canonical)")
    ap.add_argument("--host", default=None, help="broker host (alternative to --listen)")
    ap.add_argument("--port", type=int, default=None, help="broker port (alternative to --listen)")
    ap.add_argument(
        "--topic",
        action="append",
        default=[],
        help="topic filter to subscribe at QoS 1 (repeatable)",
    )
    ap.add_argument("--out", required=True, help="NDJSON output file (appended, flushed per message)")
    ap.add_argument("--facts", default=None, help="JSON facts file (rewritten atomically per message)")
    ap.add_argument("--seen", default=None, help="event_id seen-set file, persisted across restarts")
    ap.add_argument("--ready-file", default=None, help="marker written after SUBACK")
    ap.add_argument("--client-id", default="moonflux-result-consumer", help="MQTT client id")
    ap.add_argument("--max-events", type=int, default=0, help="exit after N accepted events (0 = unbounded)")
    ap.add_argument("--duration-ms", "--duration", dest="duration_ms", type=int, default=0, help="exit after MS milliseconds (0 = unbounded)")
    ap.add_argument("--connect-timeout-ms", type=int, default=5000, help="CONNECT/SUBACK timeout")
    ap.add_argument("--username", default=None)
    ap.add_argument("--password", default=None)
    args = ap.parse_args(argv)

    if not args.topic:
        ap.error("at least one --topic is required")
    if args.listen is not None:
        if args.host is not None or args.port is not None:
            ap.error("use either --listen host:port or --host/--port, not both")
        if ":" not in args.listen:
            ap.error("--listen wants host:port")
        host, port = args.listen.rsplit(":", 1)
        try:
            args.port = int(port)
        except ValueError:
            ap.error("--listen port is not an integer: %r" % port)
        args.host = host
    else:
        if args.host is None or args.port is None:
            ap.error("provide --listen host:port or both --host and --port")

    consumer = Consumer(args)

    def on_signal(signum, frame):
        consumer.stop = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    return consumer.run()


if __name__ == "__main__":
    sys.exit(main())
