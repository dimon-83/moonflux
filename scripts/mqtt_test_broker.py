#!/usr/bin/env python3
"""A minimal MQTT 3.1.1 broker — the P19 gate's independent peer.

Deliberately not a library and not a mirror of the client: the gate's
job is to assert against bytes on the wire, so this speaks the protocol
straight from the specification (CONNECT/CONNACK, SUBSCRIBE/SUBACK,
PUBLISH both ways, PINGREQ/PINGRESP), records what it saw, and pushes
the messages it was told to push. Same spirit as mfs_probe.py: an
independent second implementation is what makes the assertions about
the *server side* rather than about the client's intentions.

Usage:
  mqtt_test_broker.py --listen 127.0.0.1:19801 \
      --publish sensors:alpha --publish sensors:beta \
      --facts broker.facts            # connect/subscribe facts, appended
      --received received.txt         # payloads published *to* the broker
      [--refuse]                      # refuse CONNECT (rc=5)

Each connection runs in its own thread: the source and sink under test
are separate MQTT sessions, and a single-threaded fixture would make
the second one wait for the first to disconnect — which never happens
to a subscription.
"""
import argparse
import socket
import ssl
import struct
import sys
import threading

TYPE_CONNECT = 1
TYPE_CONNACK = 2
TYPE_PUBLISH = 3
TYPE_PUBACK = 4
TYPE_SUBSCRIBE = 8
TYPE_SUBACK = 9
TYPE_PINGREQ = 12
TYPE_PINGRESP = 13
TYPE_DISCONNECT = 14


def read_exact(conn, n):
    out = b""
    while len(out) < n:
        chunk = conn.recv(n - len(out))
        if not chunk:
            raise ConnectionError("closed mid-packet")
        out += chunk
    return out


def read_packet(conn):
    """One control packet: (type_flags, body)."""
    first = read_exact(conn, 1)[0]
    remaining = 0
    multiplier = 1
    while True:
        digit = read_exact(conn, 1)[0]
        remaining += (digit & 0x7F) * multiplier
        multiplier *= 128
        if not digit & 0x80:
            break
    return first, read_exact(conn, remaining)


def encode_remaining_length(n):
    out = b""
    while True:
        digit = n % 128
        n //= 128
        if n:
            digit |= 0x80
        out += bytes([digit])
        if not n:
            return out


def packet(type_flags, body):
    return bytes([type_flags]) + encode_remaining_length(len(body)) + body


def mqtt_string(text):
    raw = text.encode("utf-8")
    return struct.pack(">H", len(raw)) + raw


def read_mqtt_string(body, at):
    length = struct.unpack(">H", body[at : at + 2])[0]
    text = body[at + 2 : at + 2 + length].decode("utf-8", "replace")
    return text, at + 2 + length


class Broker:
    def __init__(
        self,
        publishes,
        facts_path,
        received_path,
        refuse,
        tls_cert=None,
        tls_key=None,
        push_qos=0,
        drop_after_ack=False,
    ):
        self.publishes = publishes  # [(topic, payload bytes)]
        self.facts_path = facts_path
        self.received_path = received_path
        self.refuse = refuse
        self.tls_cert = tls_cert
        self.tls_key = tls_key
        self.push_qos = push_qos
        self.drop_after_ack = drop_after_ack
        self.push_index = 0
        self.lock = threading.Lock()
        self.tls_context = None
        if tls_cert and tls_key:
            self.tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.tls_context.load_cert_chain(tls_cert, tls_key)

    def fact(self, line):
        if self.facts_path:
            with self.lock, open(self.facts_path, "a") as fh:
                fh.write(line + "\n")
                fh.flush()

    def received(self, payload):
        if self.received_path:
            with self.lock, open(self.received_path, "a") as fh:
                fh.write(payload.decode("utf-8", "replace") + "\n")
                fh.flush()

    def handle(self, conn):
        try:
            type_flags, body = read_packet(conn)
            if type_flags >> 4 != TYPE_CONNECT:
                self.fact("unexpected packet %d before CONNECT" % (type_flags >> 4))
                return
            name, at = read_mqtt_string(body, 0)
            level = body[at]
            flags = body[at + 1]
            at += 2
            keepalive = struct.unpack(">H", body[at : at + 2])[0]
            at += 2
            client_id, at = read_mqtt_string(body, at)
            will_topic = "-"
            will_payload = "-"
            if flags & 0x04:
                will_topic, at = read_mqtt_string(body, at)
                will_payload, at = read_mqtt_string(body, at)
            user = "-"
            if flags & 0x80:
                user, at = read_mqtt_string(body, at)
            password = "-"
            if flags & 0x40:
                password, at = read_mqtt_string(body, at)
            self.fact(
                "connect client_id=%s name=%s level=%d clean=%d keepalive=%d user=%s"
                % (client_id, name, level, 1 if flags & 0x02 else 0, keepalive, user)
            )
            if will_topic != "-":
                self.fact(
                    "connect_will client_id=%s will_topic=%s will_payload=%s will_qos=%d will_retain=%d password=%s"
                    % (
                        client_id,
                        will_topic,
                        will_payload,
                        (flags >> 3) & 0x03,
                        1 if flags & 0x20 else 0,
                        password,
                    )
                )
            elif password != "-":
                self.fact("connect_password client_id=%s password=%s" % (client_id, password))
            if self.refuse:
                conn.sendall(packet(TYPE_CONNACK << 4, bytes([0, 5])))  # not authorized
                return
            conn.sendall(packet(TYPE_CONNACK << 4, bytes([0, 0])))
            while True:
                type_flags, body = read_packet(conn)
                kind = type_flags >> 4
                if kind == TYPE_SUBSCRIBE:
                    packet_id = body[0:2]
                    topic, at = read_mqtt_string(body, 2)
                    requested_qos = body[at] if at < len(body) else 0
                    self.fact("subscribe topic=%s" % topic)
                    self.fact(
                        "subscribe_qos topic=%s requested=%d"
                        % (topic, requested_qos)
                    )
                    granted_qos = 1 if requested_qos == 1 and self.push_qos == 1 else 0
                    conn.sendall(
                        packet(TYPE_SUBACK << 4, packet_id + bytes([granted_qos]))
                    )
                    to_send = []
                    with self.lock:
                        if self.drop_after_ack:
                            # One push per connection: after the client's PUBACK
                            # the broker closes, so the source must reconnect and
                            # resubscribe to receive the next one.
                            while self.push_index < len(self.publishes):
                                candidate = self.publishes[self.push_index]
                                self.push_index += 1
                                if candidate[0] == topic:
                                    to_send.append(candidate)
                                    break
                        else:
                            to_send = [p for p in self.publishes if p[0] == topic]
                    push_pid = 1
                    for pub_topic, payload in to_send:
                        if self.push_qos == 1:
                            pub_type = (TYPE_PUBLISH << 4) | 0x02
                            pub_body = (
                                mqtt_string(topic)
                                + struct.pack(">H", push_pid)
                                + payload
                            )
                            push_pid += 1
                        else:
                            pub_type = TYPE_PUBLISH << 4
                            pub_body = mqtt_string(topic) + payload
                        conn.sendall(packet(pub_type, pub_body))
                elif kind == TYPE_PUBLISH:
                    qos = (type_flags >> 1) & 0x03
                    topic, at = read_mqtt_string(body, 0)
                    pub_packet_id = 0
                    if qos > 0:
                        packet_id = body[at : at + 2]
                        pub_packet_id = struct.unpack(">H", packet_id)[0]
                        at += 2
                        conn.sendall(packet(TYPE_PUBACK << 4, packet_id))
                    self.fact("publish topic=%s" % topic)
                    self.fact(
                        "publish_detail topic=%s qos=%d retain=%d packet_id=%d"
                        % (topic, qos, 1 if type_flags & 0x01 else 0, pub_packet_id)
                    )
                    self.received(body[at:])
                elif kind == TYPE_PUBACK:
                    ack_id = body[0:2]
                    self.fact("puback packet_id=%d" % struct.unpack(">H", ack_id)[0])
                    if self.drop_after_ack:
                        return
                elif kind == TYPE_PINGREQ:
                    conn.sendall(packet(TYPE_PINGRESP << 4, b""))
                elif kind == TYPE_DISCONNECT:
                    return
                # anything else: ignore, like a broker with more features
        except (ConnectionError, OSError):
            return
        finally:
            conn.close()

    def serve(self, host, port):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((host, port))
        listener.listen(8)
        print("mqtt test broker listening on %s:%d" % (host, port), flush=True)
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
    ap.add_argument(
        "--publish",
        action="append",
        default=[],
        help="topic:payload to push on SUBSCRIBE (repeatable)",
    )
    ap.add_argument("--facts", default=None)
    ap.add_argument("--received", default=None)
    ap.add_argument("--refuse", action="store_true")
    ap.add_argument("--tls-cert", default=None)
    ap.add_argument("--tls-key", default=None)
    ap.add_argument("--push-qos", type=int, choices=[0, 1], default=0)
    ap.add_argument("--drop-after-ack", action="store_true")
    args = ap.parse_args()
    host, port = args.listen.rsplit(":", 1)
    publishes = []
    for item in args.publish:
        topic, payload = item.split(":", 1)
        publishes.append((topic, payload.encode("utf-8")))
    Broker(
        publishes,
        args.facts,
        args.received,
        args.refuse,
        tls_cert=args.tls_cert,
        tls_key=args.tls_key,
        push_qos=args.push_qos,
        drop_after_ack=args.drop_after_ack,
    ).serve(host, int(port))


if __name__ == "__main__":
    sys.exit(main())
