import json
import os
import socket
import sys
import threading
import time

# Ensure the sibling `proto` directory is available when running this script directly.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.abspath(os.path.join(CURRENT_DIR, os.pardir))
if PARENT_DIR not in sys.path:
    sys.path.insert(0, PARENT_DIR)

from proto import message_pb2  # noqa: E402

# Resolve config.json so each client can look up its node metadata.
CONFIG_PATH = os.path.join(PARENT_DIR, "config.json")

# Retain previous default host to fall back when config is missing or broken.
DEFAULT_SERVER_HOST = "127.0.0.1"


# Load the shared configuration so we can resolve server endpoint and local node_id.
def load_config():
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as config_file:
            return json.load(config_file)
    except FileNotFoundError:
        print("config.json not found; cannot determine routing information.")
        sys.exit(1)
    except json.JSONDecodeError as exc:
        print(f"config.json is invalid JSON: {exc}")
        sys.exit(1)


class LogicalClock:
    """Simple Lamport-style logical clock shared across outbound payloads."""

    def __init__(self):
        self.value = int(time.time() * 1000)

    def tick(self):
        current = int(time.time() * 1000)
        self.value = max(self.value + 1, current)
        return self.value


def make_payload(node_id, text, clock):
    """Build a unified chat payload so JSON and PROT stay in sync."""
    logical_time = clock.tick()
    return {
        "type": "chat",
        "sender": node_id,
        "text": text,
        "timestamp": int(time.time()),
        "msg_id": f"{node_id}-{logical_time}",
        "clock": logical_time,
    }


def encode_and_send(sock, proto, payload):
    """Serialize the payload using the negotiated protocol before sending."""
    if proto == "json":
        encoded = json.dumps(payload).encode("utf-8")
        header = b"JSON"
    else:
        msg = message_pb2.Message()
        msg.type = payload.get("type", "")
        msg.sender = payload.get("sender", "")
        msg.text = payload.get("text", "")
        msg.timestamp = int(payload.get("timestamp", time.time()))
        msg.msg_id = payload.get("msg_id", "")
        msg.clock = int(payload.get("clock", 0))
        encoded = msg.SerializeToString()
        header = b"PROT"
    sock.sendall(header + encoded)


def heartbeat_sender(sock, sender_name, clock, interval=5):
    """Periodically push heartbeat frames so the server can prune stale sockets."""
    while True:
        time.sleep(interval)
        try:
            pb = message_pb2.Message()
            pb.sender = sender_name
            pb.type = "heartbeat"
            pb.timestamp = int(time.time())
            pb.clock = clock.tick()
            encoded = pb.SerializeToString()
            header = b"PROT"
            sock.sendall(header + encoded)
        except Exception as err:
            print(f"Error sending heartbeat: {err}")
            break


def send_ack(sock, sender_name, msg_id, clock):
    """Fire a protobuf ACK carrying the referenced msg_id back to the server."""
    pb = message_pb2.Message()
    pb.sender = sender_name
    pb.type = "ack"
    pb.msg_id = msg_id
    pb.timestamp = int(time.time())
    pb.clock = clock.tick()
    encoded = pb.SerializeToString()
    header = b"PROT"
    sock.sendall(header + encoded)


def recv_message(sock, node_id, clock):
    """Continuously read server traffic and ack PROT chats on arrival."""
    while True:
        try:
            header = sock.recv(4)
            if not header:
                print("Server closed the connection.")
                break

            proto = header.decode()
            data = sock.recv(1024)
            if not data:
                print("Server closed the connection.")
                break

            if proto == "JSON":
                msg = json.loads(data.decode())
                if msg.get("type") == "register":
                    # Ignore registration acknowledgements so the console stays focused on chat.
                    continue
                print(f"Received JSON message: {msg}")
            elif proto == "PROT":
                pb = message_pb2.Message()
                pb.ParseFromString(data)
                if pb.type in {"register", "heartbeat", "ack"}:
                    # Skip housekeeping payloads because they do not belong in the chat transcript.
                    continue
                msg = {
                    "sender": pb.sender,
                    "text": pb.text,
                    "timestamp": pb.timestamp,
                    "type": pb.type,
                    "msg_id": pb.msg_id,
                    "clock": pb.clock,
                }
                print(f"Received PROT message: {msg}")
                if pb.type == "chat":
                    try:
                        send_ack(
                            sock, node_id, pb.msg_id, clock
                        )  # ACK immediately so the server can tally delivery.
                    except Exception as ack_err:
                        print(f"Error sending ACK for {pb.msg_id}: {ack_err}")
            else:
                print(f"Invalid protocol: {proto}")
        except Exception as err:
            print(f"Error receiving message: {err}")
            break


def main():
    if len(sys.argv) < 5 or sys.argv[1] != "--port" or sys.argv[3] != "--proto":
        print("Usage: python node.py --port <PORT> --proto <json|protobuf>")
        return

    try:
        port = int(sys.argv[2])
    except ValueError:
        print("Port must be an integer.")
        return

    proto = sys.argv[4].lower()
    if proto not in {"json", "protobuf"}:
        print("Protocol must be either 'json' or 'protobuf'.")
        return

    # Pull server/node metadata so CLI args map to logical identities and routing endpoints.
    config = load_config()
    server_cfg = config.get("server", {})
    server_host = server_cfg.get("host", DEFAULT_SERVER_HOST)
    server_port = int(server_cfg.get("port", port))
    nodes = config.get("nodes", [])
    node_info = next(
        (node for node in nodes if int(node.get("port", -1)) == port), None
    )
    if not node_info:
        print(f"No node configuration found for port {port}.")
        return
    node_id = node_info.get("node_id")
    if not node_id:
        print(f"Node configuration for port {port} is missing node_id.")
        return

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    clock = LogicalClock()
    try:
        sock.connect((server_host, server_port))
    except OSError as exc:
        print(f"Failed to connect to server: {exc}")
        return

    print(
        f"Connected to server {server_host}:{server_port} as {node_id} using protocol {proto}"
    )

    # Immediately announce ourselves so the server can build its routing table.
    if proto == "json":
        register_msg = {
            "type": "register",
            "node_id": node_id,
            "port": port,
            "timestamp": int(time.time()),
            "clock": clock.tick(),
            "msg_id": "",
        }
        encoded_register = json.dumps(register_msg).encode()
        sock.sendall(b"JSON" + encoded_register)
    else:
        pb_register = message_pb2.Message()
        pb_register.sender = node_id
        pb_register.type = "register"
        pb_register.text = str(port)
        pb_register.timestamp = int(time.time())
        pb_register.clock = clock.tick()
        encoded_register = pb_register.SerializeToString()
        sock.sendall(b"PROT" + encoded_register)

    threading.Thread(
        target=recv_message, args=(sock, node_id, clock), daemon=True
    ).start()
    threading.Thread(
        target=heartbeat_sender, args=(sock, node_id, clock), daemon=True
    ).start()

    try:
        while True:
            text = input("> ")
            if text == "bye":
                print("Closing connection.")
                break
            elif proto == "json":
                payload = make_payload(node_id, text, clock)
                encode_and_send(sock, "json", payload)
            elif proto == "protobuf":
                payload = make_payload(node_id, text, clock)
                encode_and_send(sock, "protobuf", payload)
    except KeyboardInterrupt:
        print("\nClosing connection.")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
