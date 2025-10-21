# Architecture Overview

The system is composed of one TCP server and multiple clients that negotiate either JSON or protobuf wire formats.

## Server Responsibilities

- Accept incoming TCP sockets and maintain a routing table keyed by `node_id`.
- Track the last-seen timestamp per socket; drop inactive clients after a heartbeat timeout.
- Normalise chat payloads via `make_payload` and fan them out through `broadcast_chat`.
- For protobuf peers, maintain an ACK table (`msg_id -> expected / received`) and track outstanding recipients for potential retries.

## Client Responsibilities

- Register with the server using the chosen protocol (`JSON` or `(PROT)`).
- Pump heartbeats to keep the connection alive.
- Render chat traffic on the console and acknowledge protobuf chats automatically.
- Generate Lamport-style logical clocks to ensure global ordering even across mixed protocols.

## Data Flow

```mermaid
sequenceDiagram
    participant Client A (JSON)
    participant Server
    participant Client B (PROT)

    Client A->>Server: JSON chat payload
    Server->>Client B: PROT chat payload
    Client B-->>Server: PROT ACK
    Server->>Client A: JSON chat payload
```

## Future Enhancements

- Persist ACK tables and message history for replay across server restarts.
- Introduce pluggable transport adaptors (WebSockets, QUIC).
- Expose metrics endpoints for ACK latency and resend counts.
