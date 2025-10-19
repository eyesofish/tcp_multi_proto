import json
import os
import select
import socket
import struct
import sys
import time
import threading
# Ensure the sibling `proto` directory is importable when running this script directly.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.abspath(os.path.join(CURRENT_DIR, os.pardir))
if PARENT_DIR not in sys.path:
    sys.path.insert(0, PARENT_DIR)

from proto import message_pb2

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
        print(f"Invalid config.json content ({exc}); using default server endpoint 127.0.0.1:8080")
    return "127.0.0.1", 8080

# Cache the resolved host/port so socket setup can rely on the config-driven endpoint.
HOST, PORT = load_server_config()

# Remove bookkeeping for a disconnected client so routing stays clean.
def cleanup_connection(sock, clients, last_seen, routing_table, node_by_socket):
    try:
        clients.remove(sock)
    except ValueError:
        pass
    last_seen.pop(sock, None)
    node_id = node_by_socket.pop(sock, None)
    if node_id:
        routing_table.pop(node_id, None)
        print(f"Removed routing entry for node {node_id}")
    try:
        sock.close()
    except OSError:
        pass

# Background watcher that drops stale clients from both the connection list and routing table.
def monitor_heartbeats(clients, last_seen, routing_table, node_by_socket, timeout=10):
    while True:
        now = time.time()
        for conn, last_time in list(last_seen.items()):
            if now - last_time > timeout:
                print(f"Client {conn.getpeername()} timed out due to inactivity.")
                cleanup_connection(conn, clients, last_seen, routing_table, node_by_socket)
        time.sleep(5)

# Broadcast chat payloads, pruning routing metadata if a send operation fails.
def broadcast(sender_sock ,msg_data ,clients, last_seen, routing_table, node_by_socket):
    for sock in clients[:]:
        if sock != sender_sock:
            try:
                sock.sendall(msg_data)
            except Exception as e:
                print(f"Error sending message to a client: {e}")
                cleanup_connection(sock, clients, last_seen, routing_table, node_by_socket)

def main ():
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((HOST, PORT))
    server_sock.listen()
    print(f"Server listening on {HOST}:{PORT}")
    last_seen={
        
    }
    clients = []
    routing_table = {}  # Track node_id -> socket mappings for registered nodes.
    node_by_socket = {}  # Track reverse socket -> node_id mappings for quick cleanup.
    threading.Thread(target=monitor_heartbeats, args=(clients, last_seen, routing_table, node_by_socket), daemon=True).start()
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
                        cleanup_connection(sock, clients, last_seen, routing_table, node_by_socket)
                        continue
                    #    update last seen time
                    last_seen[sock] = time.time() 
                    proto = header.decode()
                    data = sock.recv(1024)
                    if proto == "JSON":
                        try:
                            msg = json.loads(data.decode())
                            if msg.get("type") == "register":
                                # Update server-side routing table when a JSON client registers.
                                node_id = msg.get("node_id")
                                if node_id:
                                    routing_table[node_id] = sock
                                    node_by_socket[sock] = node_id
                                    print(f"Registered JSON client {node_id} on port {msg.get('port')}")
                                else:
                                    print("Register message missing node_id; ignoring.")
                                continue
                            if msg.get("type") == "heartbeat":
                                # Keep JSON heartbeat traffic from flooding the broadcast path.
                                print(f"Heartbeat received from {msg.get('node_id', 'unknown JSON node')}")
                                continue
                            print(f"Received JSON message: {msg}")
                            print(f"[Server] JSON from {msg.get('sender')}: {msg.get('text')}")
                        except Exception as e:
                            print(f"Error decoding JSON: {e}")
                            continue
                    elif proto == "PROT":
                        pb = message_pb2.Message()
                        try:
                            pb.ParseFromString(data)
                            if pb.type =="heartbeat":
                                print(f"Heartbeat received from {pb.sender}")
                                continue
                            if pb.type == "register":
                                # Capture protobuf registrations so follow-up traffic can be routed by node_id.
                                routing_table[pb.sender] = sock
                                node_by_socket[sock] = pb.sender
                                print(f"Registered PROT client {pb.sender} on port {pb.text}")
                                continue
                            if pb.type != "chat":
                                # Drop unknown protobuf control messages instead of rebroadcasting them blindly.
                                print(f"Unhandled PROT message type {pb.type} from {pb.sender}")
                                continue
                            msg = {"sender": pb.sender, "text": pb.text, "timestamp": pb.timestamp}
                            print(f"[Server] PROT from {msg['sender']}: {msg['text']}")
                        except Exception as e:
                            print(f"Error parsing protobuf: {e}")
                            continue
                    else:
                        print("Unknown protocol")
                        continue
                    broadcast(sock, header + data, clients, last_seen, routing_table, node_by_socket)
                except Exception as e:
                    print(f"Error receiving data: {e}")
                    cleanup_connection(sock, clients, last_seen, routing_table, node_by_socket)            
if __name__ == "__main__":
    main()                                      
