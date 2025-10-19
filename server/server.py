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

HOST = "127.0.0.1"
PORT=8080
def monitor_heartbeats(clients, last_seen, timeout=10):
    while True:
        now = time.time()
        for conn, last_time in list(last_seen.items()):
            if now - last_time > timeout:
                print(f"Client {conn.getpeername()} timed out due to inactivity.")
                try:
                    clients.remove(conn)
                except ValueError:
                    pass
                last_seen.pop(conn, None)
                conn.close()
        time.sleep(5)
def broadcast(sender_sock ,msg_data ,clients):
    for sock in clients[:]:
        if sock != sender_sock:
            try:
                sock.sendall(msg_data)
            except Exception as e:
                print(f"Error sending message to a client: {e}")
                try:
                    clients.remove(sock)
                except ValueError:
                    pass
                sock.close()

def main ():
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((HOST, PORT))
    server_sock.listen()
    print(f"Server listening on {HOST}:{PORT}")
    last_seen={
        
    }
    clients = []
    threading.Thread(target=monitor_heartbeats, args=(clients, last_seen), daemon=True).start()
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
                        try:
                            clients.remove(sock)
                        except ValueError:
                            pass
                        sock.close()
                        continue
                    #    update last seen time
                    last_seen[sock] = time.time() 
                    proto = header.decode()
                    data = sock.recv(1024)
                    if proto == "JSON":
                        try:
                            msg = json.loads(data.decode())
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
                            elif pb.type !="chat":
                                msg = {"sender": pb.sender, "text": pb.text, "timestamp": pb.timestamp}
                                print(f"[Server] PROT from {msg['sender']}: {msg['text']}")
                        except Exception as e:
                            print(f"Error parsing protobuf: {e}")
                            continue
                    else:
                        print("Unknown protocol")
                        continue
                    broadcast(sock, header + data, clients)
                except Exception as e:
                    print(f"Error receiving data: {e}")
                    try:
                        clients.remove(sock)
                    except ValueError:
                        pass
                    sock.close()            
if __name__ == "__main__":
    main()                                      
