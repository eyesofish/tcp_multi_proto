# Demo Scenarios

These walkthroughs help you demonstrate the system to interviewers or stakeholders.

## Mixed Protocol Chat

1. Start the server: `python server/server.py`.
2. Launch one JSON client (`--proto json`) and one protobuf client (`--proto protobuf`).
3. Send a message from the JSON client and point out that both clients receive the payload.
4. Send a message from the protobuf client and highlight the server logs showing ACK tracking.

## Outstanding ACKs

1. Start two protobuf clients.
2. From client A, send a message.
3. Disconnect client B before its ACK arrives (Ctrl+C).
4. Observe the server logging `awaiting ACKs` as it waits for the missing acknowledgement.

## Heartbeat Timeout

1. Start the server and a protobuf client.
2. Modify the client to pause heartbeats (`heartbeat_sender` sleep).
3. Watch the server remove the socket and purge pending ACK tracking for that node.

## JSON Fallback

1. Start two JSON clients.
2. Demonstrate that chat still works even though ACK tracking is skipped.
3. Explain how the routing table enables you to later add ACK semantics for JSON if desired.
