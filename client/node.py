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

HOST = "127.0.0.1"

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
                print(f"Received JSON message: {msg}")
            elif proto == "PROT":
                pb = message_pb2.Message()
                pb.ParseFromString(data)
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

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((HOST, port))
    except OSError as exc:
        print(f"Failed to connect to server: {exc}")
        return

    print(f"Connected to server on port {port} using protocol {proto}")
    threading.Thread(target=recv_message, args=(sock,), daemon=True).start()
    threading.Thread(target=heartbeat_sender, args=(sock, f"Client-{port}"), daemon=True).start()

    try:
        while True:

            text = input("> ")
            if text == "bye":
                print("Closing connection.")
                break
            elif proto == "json":
                msg = {"sender": f"Client-{port}", "text": text, "timestamp": int(time.time())}
                encoded = json.dumps(msg).encode()
                header = b"JSON"
                sock.sendall(header + encoded)
            elif proto == "protobuf":
                pb = message_pb2.Message()
                pb.sender = f"Client-{port}"
                pb.text = text
                pb.timestamp = int(time.time())
                encoded = pb.SerializeToString()
                header = b"PROT"
                sock.sendall(header + encoded)
    except KeyboardInterrupt:
        print("\nClosing connection.")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
