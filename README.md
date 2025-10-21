# TCP Multi-Protocol Chat Demo

This repository showcases a Python chat system that delivers the same payload to clients that speak different wire formats. JSON clients register through a plain-text handshake, while protobuf clients negotiate a compact binary protocol (`PROT`) that adds acknowledgement tracking and heartbeat-based pruning.

## Key Features

- **Dual protocol support** – one server fans out messages to both JSON and protobuf clients.
- **Reliable delivery scaffolding for protobuf peers** – Lamport-style clocks, explicit ACK frames, and heartbeat pruning keep the routing table consistent.
- **Config-driven topology** – `config.json` describes server binding info and node metadata so you can spin up multiple clients quickly.
- **Extensible control plane** – heartbeats, register, and ACK flows are normalized through a shared payload helper.

> The accompanying GitHub Actions workflow (added in `.github/workflows/ci.yml`) runs linting and static checks on every push or pull request so visitors can assess build health at a glance.

## Repository Layout

```
.
├── client/           # Interactive client CLI supporting JSON or protobuf transports
├── proto/            # Protobuf schema (`message.proto`) and generated Python module
├── server/           # Multi-protocol TCP server with ACK tracking
├── config.json       # Sample topology (server binding + node definitions)
├── README.md         # You are here
└── docs/             # Additional documentation (architecture, demos, references)
```

## Quick Start

1. **Install dependencies**

   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. **Launch the server**

   ```bash
   python server/server.py
   ```

3. **Start a client node**

   ```bash
   # JSON client on port 5001
   python client/node.py --port 5001 --proto json

   # Protobuf client on port 5002
   python client/node.py --port 5002 --proto protobuf
   ```

4. **Chat between nodes**

   Type messages in the client terminal. Protobuf peers will auto-acknowledge deliveries, and the server will log outstanding acknowledgements so you can see which nodes still owe an ACK.

### Configuration

`config.json` supplies a default server host/port and a list of node definitions. Add or adjust entries when deploying extra clients:

```json
{
  "nodes": [
    { "node_id": "Node5001", "host": "127.0.0.1", "port": 5001 }
  ],
  "server": { "host": "127.0.0.1", "port": 8080 }
}
```

## Development Workflow

- **Formatting & linting** – Run `ruff check .` and `ruff format .` (see `requirements-dev.txt`) before committing.
- **Static checks** – The CI workflow mirrors the same lint commands to prevent regressions.
- **Protocol buffers** – Update `proto/message.proto` and regenerate Python bindings with:

  ```bash
  python -m grpc_tools.protoc -I proto --python_out=proto proto/message.proto
  ```

## Contributing

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) for setup instructions, coding standards, and the review process. By participating you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Roadmap Ideas

- Expand resend logic with exponential backoff and delivery metrics.
- Add integration tests that spin up the server and multiple clients automatically.
- Provide a lightweight web dashboard for tracing ACK state in real time.

## License

This project is licensed under the [MIT License](LICENSE).
