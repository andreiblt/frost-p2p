## Run (2-of-3 Signing)

Set the threshold in `src/main.rs` to `(2u16, 3u16)` and run four terminals: one coordinator + three peers. The coordinator triggers keygen and signing; the signature is valid once **any 2** of the 3 peers produce shares.

> Start the peers first and then the coordinator to ensure they discover each other via mDNS. The coordinator will print the session ID and listen address on startup.

Coordinator:
```bash
RUST_LOG=info TRIGGER_INIT=1 SIGN_MESSAGE="hello" cargo run
```

Peers (3x):
```bash
RUST_LOG=info cargo run
```

Look for `is_signature_valid=true` in the coordinator logs. The signing flow lives in `src/handlers/gossip/keysign_init.rs`, `src/handlers/gossip/keysign_share.rs`, and `src/handlers/gossip/aggregate.rs`.

## Authentication & Peer Identity

Each node generates an ephemeral libp2p `ed25519` identity at startup (`src/main.rs` and `src/behaviour.rs`). This `PeerId` is used to identify participants and derive FROST identifiers (`src/handlers/gossip/utils.rs`). There is no on-disk identity persistence in this demo.

## Confidentiality & Integrity

Transport connections use libp2p **Noise** (`src/main.rs`) for encryption and authentication at the connection level. Gossipsub messages are **signed** (message authenticity is set to `Signed` in `src/behaviour.rs`) to provide integrity and source authenticity. Request/response traffic is JSON-encoded over the same encrypted transport.

## Key Share Storage

FROST key packages are written to `frost_secrets/{session_id}-{peer_id}.keypkg` with `0600` permissions on Unix (`src/handlers/request_response/utils.rs`).

## Security Status

Recent hardening implemented:
- Moved DKG Round 2 packages to private session state so they are not part of serializable public state.
- Added:
  * explicit `KeygenInit` payload with initiator + participant allowlist.
  * strict `KeygenFinalize` checks: sender must already be a known participant, participant map/identifiers must match local state, and unknown sessions are rejected.
  * Round 2 request/response sender validation to reject non-participants and identifier mismatches.
- Enforced participant allowlist in `KeygenCommit`; unknown senders and identifier mismatches are rejected.
- Replaced full-session `KeygenFinalize` broadcast with a minimal finalize payload.
- Enforced `SignInit` authorization: only the session initiator can trigger signing.
- Enforced `SignShares` authorization: only the initiator can send the signing package.
- Bound signing to the approved message by rejecting `SigningPackage` messages that do not match stored `signing_message`.
- Made signing nonces single-use by consuming them immediately after successful share generation.
- Made duplicate `SignInit` idempotent for participants by reusing existing commitments instead of regenerating nonces.
- Restricted `SignAggregate` to accept shares only from identifiers in the active signing commitments set.
- Allowed same-signer share replacement at the initiator so a bad first share does not permanently stall aggregation.
- Cleared signing state after successful signature aggregation.
- Updated gossipsub message-id derivation to include source and sequence number to avoid dropping distinct finalize messages with identical payloads.
