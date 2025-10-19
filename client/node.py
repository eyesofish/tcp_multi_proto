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

from proto import message_pb2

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

def heartbeat_sender(sock, sender_name, interval=5):
    """定期发送心跳消息的线程函数"""
    while True:
        time.sleep(interval)
        try:
            pb = message_pb2.Message()
            pb.sender = sender_name
            pb.type = "heartbeat"
            pb.timestamp = int(time.time())
            encoded = pb.SerializeToString()
            header = b"PROT"
            sock.sendall(header + encoded)
        except Exception as e:
            print(f"Error sending heartbeat: {e}")
            break
def recv_message(sock):
    """接收消息的辅助函数"""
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
                if pb.type in {"register", "heartbeat"}:
                    # Skip housekeeping payloads because they do not belong in the chat transcript.
                    continue
                msg = {"sender": pb.sender, "text": pb.text, "timestamp": pb.timestamp}
                print(f"Received PROT message: {msg}")
            else:
                print(f"Invalid protocol: {proto}")
        except Exception as e:
            print(f"Error receiving message: {e}")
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
    node_info = next((node for node in nodes if int(node.get("port", -1)) == port), None)
    if not node_info:
        print(f"No node configuration found for port {port}.")
        return
    node_id = node_info.get("node_id")
    if not node_id:
        print(f"Node configuration for port {port} is missing node_id.")
        return

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((server_host, server_port))
    except OSError as exc:
        print(f"Failed to connect to server: {exc}")
        return

    print(f"Connected to server {server_host}:{server_port} as {node_id} using protocol {proto}")

    # Immediately announce ourselves so the server can build its routing table.
    if proto == "json":
        register_msg = {
            "type": "register",
            "node_id": node_id,
            "port": port,
            "timestamp": int(time.time()),
        }
        encoded_register = json.dumps(register_msg).encode()
        sock.sendall(b"JSON" + encoded_register)
    else:
        pb_register = message_pb2.Message()
        pb_register.sender = node_id
        pb_register.type = "register"
        pb_register.text = str(port)
        pb_register.timestamp = int(time.time())
        encoded_register = pb_register.SerializeToString()
        sock.sendall(b"PROT" + encoded_register)

    threading.Thread(target=recv_message, args=(sock,), daemon=True).start()
    threading.Thread(target=heartbeat_sender, args=(sock, node_id), daemon=True).start()

    try:
        while True:

            text = input("> ")
            if text == "bye":
                print("Closing connection.")
                break
            elif proto == "json":
                msg = {
                    "type": "chat",  # Flag interactive payloads so the server can distinguish them from control signals.
                    "sender": node_id,
                    "text": text,
                    "timestamp": int(time.time()),
                }
                encoded = json.dumps(msg).encode()
                header = b"JSON"
                sock.sendall(header + encoded)
            elif proto == "protobuf":
                pb = message_pb2.Message()
                pb.sender = node_id
                pb.text = text
                pb.timestamp = int(time.time())
                pb.type = "chat"  # Ensure downstream consumers treat interactive messages as chat.
                encoded = pb.SerializeToString()
                header = b"PROT"
                sock.sendall(header + encoded)
    except KeyboardInterrupt:
        print("\nClosing connection.")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
