- [ ] Add libp2p dependencies + feature flags (keep them isolated)
  - [x] tcp
  - [ ] dns
  - [x] noise
  - [x] yamux
  - [x] request-response
  - [x] identify
  - [x] ping
  - [ ] relay (later)
  - [ ] dcutr (later)
  - [ ] autonat (later)

- [ ] Implement a P2pComms module (parallel to the HTTP module)
  - [x] Build a Swarm that uses:
    - [x] TCP transport
    - [x] Noise security upgrade (XX)
    - [x] stream muxer (yamux)
    - [x] identify behaviour
    - [x] ping behaviour
    - [x] request_response::Behaviour for FROST

- [ ] Implement a message envelope (route + sanity-check)
  - [ ] protocol_version
  - [ ] session_id (keep UUID if you use it today)
  - [ ] msg_kind (invite / round1 / round2 / close / etc.)
  - [ ] sender_peer_id (optional)
  - [ ] payload bytes

- [ ] Make P2pComms match existing “send/receive” API shape
  - [ ] If polling-style receive is expected, keep a local queue and expose a polling facade (drive from swarm events)

- [ ] Add a “known peers store” interface
  - [ ] Map contact name → { peer_id, multiaddrs[] }
  - [ ] Wire to Swarm::add_peer_address or send_request_with_addresses

Deliverable: a compile-time-selectable comms backend
- [ ] --comms=http (existing)
- [ ] --comms=p2p (new)
