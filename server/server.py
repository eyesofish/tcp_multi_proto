import json
import os
import select
import socket
import sys
import time
import threading

# Ensure the sibling `proto` directory is importable when running this script directly.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.abspath(os.path.join(CURRENT_DIR, os.pardir))
if PARENT_DIR not in sys.path:
    sys.path.insert(0, PARENT_DIR)

from proto import message_pb2  # noqa: E402

# Resolve the shared configuration path so we can bind to the configured server endpoint.
CONFIG_PATH = os.path.join(PARENT_DIR, "config.json")


# Load server binding info from config.json, falling back to the previous hard-coded defaults.
def load_server_config():
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as config_file:
            config_data = json.load(config_file)
            server_cfg = config_data.get("server", {})
            host = server_cfg.get("host", "127.0.0.1")
            port = int(server_cfg.get("port", 8080))
            print(f"Loaded server endpoint from config.json: {host}:{port}")
            return host, port
    except FileNotFoundError:
        print("config.json not found; using default server endpoint 127.0.0.1:8080")
    except (json.JSONDecodeError, ValueError) as exc:
        print(
            f"Invalid config.json content ({exc}); using default server endpoint 127.0.0.1:8080"
        )
    return "127.0.0.1", 8080


# Cache the resolved host/port so socket setup can rely on the config-driven endpoint.
HOST, PORT = load_server_config()
ACK_TIMEOUT_SECONDS = (
    5  # Abort pending ACK waits after this many seconds and log outstanding recipients.
)


def make_payload(sender, text, timestamp=None, clock=None, msg_id="", msg_type="chat"):
    """Build a normalized payload dict so JSON and PROT share the same fields."""
    timestamp = int(timestamp if timestamp is not None else time.time())
    if clock is None:
        clock = timestamp
    payload = {
        "type": msg_type,
        "sender": sender,
        "text": text,
        "timestamp": timestamp,
        "clock": int(clock),
        "msg_id": str(msg_id),
    }
    return payload


def encode_payload(payload, proto_name):
    """Serialize a payload for the given protocol and return (header, encoded_body)."""
    if proto_name == "json":
        return b"JSON", json.dumps(payload).encode("utf-8")
    if proto_name == "protobuf":
        msg = message_pb2.Message()
        msg.type = payload.get("type", "")
        msg.sender = payload.get("sender", "")
        msg.text = payload.get("text", "")
        msg.timestamp = int(payload.get("timestamp", time.time()))
        msg.msg_id = payload.get("msg_id", "")
        msg.clock = int(payload.get("clock", 0))
        return b"PROT", msg.SerializeToString()
    raise ValueError(f"Unsupported protocol {proto_name!r}")


# Remove bookkeeping for a disconnected client so routing stays clean.
def cleanup_connection(
    sock,
    clients,
    last_seen,
    routing_table,
    node_by_socket,
    protocol_by_socket,
    ack_table,
):
    try:
        clients.remove(sock)
    except ValueError:
        pass
    last_seen.pop(sock, None)
    protocol_by_socket.pop(sock, None)
    node_id = node_by_socket.pop(sock, None)
    if node_id:
        routing_table.pop(node_id, None)
        print(f"Removed routing entry for node {node_id}")
        # Drop pending ack expectations tied to this node so waiting deliveries can complete gracefully.
        for msg_id, ack_entry in list(ack_table.items()):
            if node_id in ack_entry["expected"]:
                ack_entry["expected"].discard(node_id)
                ack_entry["received"].discard(node_id)
                remaining = ack_entry["expected"] - ack_entry["received"]
                if not remaining:
                    print(f"{msg_id} delivered to all (recipient disconnected)")
                    ack_table.pop(msg_id, None)
                else:
                    ack_entry["created"] = time.time()
                    waiting_on = ", ".join(sorted(remaining))
                    print(
                        f"{msg_id} awaiting ACKs from {waiting_on} (recipient disconnected)"
                    )
    try:
        sock.close()
    except OSError:
        pass


# Background watcher that drops stale clients from both the connection list and routing table.
def monitor_heartbeats(
    clients,
    last_seen,
    routing_table,
    node_by_socket,
    protocol_by_socket,
    ack_table,
    timeout=10,
    ack_timeout=ACK_TIMEOUT_SECONDS,
):
    while True:
        now = time.time()
        for conn, last_time in list(last_seen.items()):
            if now - last_time > timeout:
                print(f"Client {conn.getpeername()} timed out due to inactivity.")
                cleanup_connection(
                    conn,
                    clients,
                    last_seen,
                    routing_table,
                    node_by_socket,
                    protocol_by_socket,
                    ack_table,
                )
        for msg_id, ack_entry in list(ack_table.items()):
            created = ack_entry.get("created")
            if created is None:
                continue
            if now - created > ack_timeout:
                pending = ack_entry["expected"] - ack_entry["received"]
                if pending:
                    pending_nodes = ", ".join(sorted(pending))
                    print(f"{msg_id} timed out waiting for ACKs from {pending_nodes}")
                else:
                    print(f"{msg_id} delivered to all (timeout check)")
                ack_table.pop(msg_id, None)
        time.sleep(5)


# Broadcast chat payloads and prune routing metadata when a send operation fails.
def broadcast_payload(
    sender_sock,
    payload,
    clients,
    last_seen,
    routing_table,
    node_by_socket,
    protocol_by_socket,
    ack_table,
):
    for sock in clients[:]:
        if sock == sender_sock:
            continue
        proto_name = protocol_by_socket.get(sock)
        if proto_name == "JSON":
            target_proto = "json"
        elif proto_name == "PROT":
            target_proto = "protobuf"
        else:
            # Skip sockets that have not registered a protocol yet.
            continue
        try:
            header, encoded = encode_payload(payload, target_proto)
            sock.sendall(header + encoded)
        except Exception as e:
            print(f"Error sending message to a client: {e}")
            cleanup_connection(
                sock,
                clients,
                last_seen,
                routing_table,
                node_by_socket,
                protocol_by_socket,
                ack_table,
            )


def main():
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((HOST, PORT))
    server_sock.listen()
    print(f"Server listening on {HOST}:{PORT}")
    last_seen = {}
    clients = []
    routing_table = {}  # Track node_id -> socket mappings for registered nodes.
    node_by_socket = {}  # Track reverse socket -> node_id mappings for quick cleanup.
    protocol_by_socket = {}  # Track which protocol (JSON/PROT) each socket negotiated.
    ack_table = {}  # Track outstanding PROT chat deliveries: msg_id -> {"expected", "received", "created"} metadata.
    threading.Thread(
        target=monitor_heartbeats,
        args=(
            clients,
            last_seen,
            routing_table,
            node_by_socket,
            protocol_by_socket,
            ack_table,
        ),
        daemon=True,
    ).start()
    while True:
        readable, _, _ = select.select([server_sock] + clients, [], [])
        for sock in readable:
            if sock is server_sock:
                client_sock, addr = server_sock.accept()
                clients.append(client_sock)
                print(f"New connection from {addr}")
            else:
                try:
                    header = sock.recv(4)
                    if not header:
                        print("Client disconnected")
                        cleanup_connection(
                            sock,
                            clients,
                            last_seen,
                            routing_table,
                            node_by_socket,
                            protocol_by_socket,
                            ack_table,
                        )
                        continue
                    #    update last seen time
                    last_seen[sock] = time.time()
                    proto = header.decode()
                    data = sock.recv(1024)
                    payload_to_broadcast = None
                    if proto == "JSON":
                        try:
                            msg = json.loads(data.decode())
                            msg_type = msg.get("type")
                            if msg_type == "register":
                                # Update server-side routing table when a JSON client registers.
                                node_id = msg.get("node_id")
                                if node_id:
                                    routing_table[node_id] = sock
                                    node_by_socket[sock] = node_id
                                    protocol_by_socket[sock] = "JSON"
                                    print(
                                        f"Registered JSON client {node_id} on port {msg.get('port')}"
                                    )
                                else:
                                    print("Register message missing node_id; ignoring.")
                                continue
                            if msg_type == "heartbeat":
                                # Keep JSON heartbeat traffic from flooding the broadcast path.
                                print(
                                    f"Heartbeat received from {msg.get('node_id', 'unknown JSON node')}"
                                )
                                continue
                            if msg_type == "chat":
                                sender = msg.get("sender")
                                text = msg.get("text", "")
                                timestamp = int(msg.get("timestamp") or time.time())
                                clock = int(msg.get("clock") or timestamp)
                                msg_id = f"{sender}-{int(time.time() * 1000)}"
                                payload = make_payload(
                                    sender, text, timestamp, clock, msg_id
                                )
                                msg.update(payload)
                                print(f"Received JSON message: {msg}")
                                print(f"[Server] JSON from {sender}: {text}")
                                expected_ack_nodes = {
                                    node_id
                                    for conn, node_id in node_by_socket.items()
                                    if conn != sock
                                    and protocol_by_socket.get(conn) == "PROT"
                                }
                                if expected_ack_nodes:
                                    ack_table[msg_id] = {
                                        "expected": expected_ack_nodes,
                                        "received": set(),
                                        "created": time.time(),
                                    }
                                else:
                                    print(
                                        f"{msg_id} delivered to all (no PROT peers online)"
                                    )
                                payload_to_broadcast = payload
                            else:
                                print(f"Unhandled JSON message type {msg_type}: {msg}")
                                continue
                        except Exception as e:
                            print(f"Error decoding JSON: {e}")
                            continue
                    elif proto == "PROT":
                        pb = message_pb2.Message()
                        try:
                            pb.ParseFromString(data)
                            if pb.type == "heartbeat":
                                print(f"Heartbeat received from {pb.sender}")
                                continue
                            if pb.type == "register":
                                # Capture protobuf registrations so follow-up traffic can be routed by node_id.
                                routing_table[pb.sender] = sock
                                node_by_socket[sock] = pb.sender
                                protocol_by_socket[sock] = "PROT"
                                print(
                                    f"Registered PROT client {pb.sender} on port {pb.text}"
                                )
                                continue
                            if pb.type == "ack":
                                # Record the PROT node that confirmed receipt and finish when all peers responded.
                                ack_entry = ack_table.get(pb.msg_id)
                                if not ack_entry:
                                    print(
                                        f"Unexpected ACK {pb.msg_id} from {pb.sender}"
                                    )
                                    continue
                                print(
                                    f"Acknowledgement received from {pb.sender} for {pb.msg_id}"
                                )
                                ack_entry["received"].add(pb.sender)
                                remaining = (
                                    ack_entry["expected"] - ack_entry["received"]
                                )
                                if not remaining:
                                    print(f"{pb.msg_id} delivered to all")
                                    ack_table.pop(pb.msg_id, None)
                                else:
                                    waiting_on = ", ".join(sorted(remaining))
                                    print(
                                        f"{pb.msg_id} awaiting ACKs from {waiting_on}"
                                    )
                                continue
                            if pb.type != "chat":
                                # Drop unknown protobuf control messages instead of rebroadcasting them blindly.
                                print(
                                    f"Unhandled PROT message type {pb.type} from {pb.sender}"
                                )
                                continue
                            timestamp = int(pb.timestamp or time.time())
                            clock = int(pb.clock or timestamp)
                            msg_id = f"{pb.sender}-{int(time.time() * 1000)}"
                            payload = make_payload(
                                pb.sender,
                                pb.text,
                                timestamp,
                                clock,
                                msg_id,
                                msg_type=pb.type,
                            )
                            print(
                                f"[Server] PROT from {payload['sender']}: {payload['text']}"
                            )
                            # Only registered PROT peers (excluding the sender) owe us ACKs for this message.
                            expected_ack_nodes = {
                                node_id
                                for conn, node_id in node_by_socket.items()
                                if conn != sock
                                and protocol_by_socket.get(conn) == "PROT"
                            }
                            if expected_ack_nodes:
                                ack_table[msg_id] = {
                                    "expected": expected_ack_nodes,
                                    "received": set(),
                                    "created": time.time(),
                                }
                            else:
                                print(
                                    f"{msg_id} delivered to all (no PROT peers online)"
                                )
                            payload_to_broadcast = payload
                        except Exception as e:
                            print(f"Error parsing protobuf: {e}")
                            continue
                    else:
                        print("Unknown protocol")
                        continue
                    if not payload_to_broadcast:
                        continue
                    broadcast_payload(
                        sock,
                        payload_to_broadcast,
                        clients,
                        last_seen,
                        routing_table,
                        node_by_socket,
                        protocol_by_socket,
                        ack_table,
                    )
                except Exception as e:
                    print(f"Error receiving data: {e}")
                    cleanup_connection(
                        sock,
                        clients,
                        last_seen,
                        routing_table,
                        node_by_socket,
                        protocol_by_socket,
                        ack_table,
                    )


if __name__ == "__main__":
    main()
