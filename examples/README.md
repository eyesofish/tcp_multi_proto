# Examples

These helper commands make it easy to spin up a demo topology.

## 1. Start the server

```bash
python server/server.py
```

## 2. Launch three clients (separate terminals)

```bash
# JSON client
python client/node.py --port 5001 --proto json

# Protobuf client
python client/node.py --port 5002 --proto protobuf

# Second protobuf client
python client/node.py --port 5003 --proto protobuf
```

## 3. Trigger resend behaviour

1. In the server terminal, ensure the log shows three registered clients.
2. Send a message from the JSON client and observe delivery everywhere.
3. Send another message from the first protobuf client.
4. Stop the second protobuf client before it ACKs (Ctrl+C) to watch the server log the outstanding acknowledgement.

By default the node metadata in `config.json` matches these ports, so no further configuration is required.
