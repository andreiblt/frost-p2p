use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::handlers::gossip::utils::load_key_package;
use crate::state::AppState;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: gossipsub::TopicHash,
    sender_peer: PeerId,
    local_peer: PeerId,
) {
    let curr_session = match state.sessions.get_mut(&msg.session_id) {
        Some(v) => v,
        None => {
            warn!("gossip sign part1 aborted, session not found");
            return;
        }
    };
    let initiator = match curr_session.public.initiator {
        Some(v) => v,
        None => {
            warn!("gossip sign part1 aborted, initiator not set");
            return;
        }
    };
    if sender_peer != initiator {
        warn!("gossip sign part2 ignored, SignShares sender is not initiator");
        return;
    }
    if local_peer == initiator {
        warn!("gossip sign part2 ignored, only participants can produce signing share");
        return;
    }
    let signing_message = match curr_session.public.signing_message.clone() {
        Some(v) => v,
        None => {
            warn!("gossip sign part2 aborted, signing message not set");
            return;
        }
    };
    let key_package = match load_key_package(msg.session_id, &local_peer) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part2 aborted, failed to load key package");
            return;
        }
    };
    let peer_identifier = match curr_session.public.participants_keygen.get(&local_peer) {
        Some(v) => *v,
        None => {
            warn!("gossip sign part2 aborted, peer identifier not found for participant");
            return;
        }
    };
    let signing_package = match frost_secp256k1::SigningPackage::deserialize(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part2 aborted, failed to deserialize signing package");
            return;
        }
    };
    if signing_package.message().as_slice() != signing_message.as_slice() {
        warn!("gossip sign part2 aborted, signing package message mismatch");
        return;
    }
    if signing_package
        .signing_commitment(&peer_identifier)
        .is_none()
    {
        return;
    }

    let signing_nonces = match curr_session.private.sign_nonces.get(&peer_identifier) {
        Some(v) => v,
        None => {
            warn!("gossip sign part2 aborted, signing nonces not found for participant");
            return;
        }
    };

    let signature_share =
        match frost_secp256k1::round2::sign(&signing_package, &signing_nonces, &key_package) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "gossip sign part2 aborted, failed to produce signature share");
                return;
            }
        };
    curr_session.private.sign_nonces.remove(&peer_identifier);

    let payload = frost_secp256k1::round2::SignatureShare::serialize(&signature_share);

    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::SignAggregate,
        threshold: msg.threshold,
        payload,
    };

    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
    let _ = swarm.behaviour_mut().gossipsub.publish(topic, bytes);
}
