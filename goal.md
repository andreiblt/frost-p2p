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

- [x] Implement a P2pComms module (parallel to the HTTP module)
  - [x] Build a Swarm that uses:
    - [x] TCP transport
    - [x] Noise security upgrade (XX)
    - [x] stream muxer (yamux)
    - [x] identify behaviour
    - [x] ping behaviour
    - [x] request_response::Behaviour for FROST
  
1. Discovery / Peer Manager
    - mDNS, manual addresses
    - peer registry (last_seen, addrs)
2. Session Manager
    - chooses participants
    - deterministic coordinator
    - starts session
3. FROST State Machine
    - handles Invite / Round1 / Round2 / Close
    - validates + advances
4. Transport (libp2p)
    - request/response, identify, ping

- [ ] Implement a message envelope (route + sanity-check)
  - [x] protocol_version
  - [x] session_id (keep UUID if you use it today)
  - [x] msg_kind (invite / round1 / round2 / close / etc.)
  - [x] sender_peer_id (optional)
  - [x] payload bytes

- [ ] Make P2pComms match existing “send/receive” API shape
  - [ ] If polling-style receive is expected, keep a local queue and expose a polling facade (drive from swarm events)

- [ ] Add a “known peers store” interface
  - [ ] Map contact name → { peer_id, multiaddrs[] }
  - [ ] Wire to Swarm::add_peer_address or send_request_with_addresses

Deliverable: a compile-time-selectable comms backend
- [ ] --comms=http (existing)
- [ ] --comms=p2p (new)
