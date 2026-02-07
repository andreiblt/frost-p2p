use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::AppState;

use super::utils::{get_peer_identifier, load_key_package};

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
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
        warn!("gossip sign part1 ignored, SignInit sender is not initiator");
        return;
    }
    if local_peer == initiator {
        warn!("gossip sign part1 ignored, the initiator doesn't participate in signing");
        return;
    }

    if !curr_session
        .public
        .participants_keygen
        .contains_key(&local_peer)
    {
        warn!("gossip sign part1 ignored, current peer not in signing participants");
        return;
    }

    if let Some(existing) = &curr_session.public.signing_message {
        if existing.as_slice() != msg.payload.as_slice() {
            warn!("gossip sign part1 ignored, signing message mismatch");
            return;
        }
    } else {
        curr_session.public.signing_message = Some(msg.payload.clone());
    }

    let signing_package = match load_key_package(msg.session_id, &local_peer) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part1 aborted, failed to load key package");
            return;
        }
    };
    let (nonces, commitments) = frost_secp256k1::round1::commit(
        signing_package.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let peer_identifier = match get_peer_identifier(&local_peer, msg.session_id) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part1 aborted, peer identifier derive failed");
            return;
        }
    };

    if curr_session
        .private
        .sign_nonces
        .contains_key(&peer_identifier)
    {
        let existing_commitments = match curr_session
            .public
            .signing_commitments
            .get(&peer_identifier)
        {
            Some(v) => v,
            None => {
                warn!("gossip sign part1 aborted, signing nonce already exists without commitment");
                return;
            }
        };
        let payload = match existing_commitments.serialize() {
            Ok(v) => v,
            Err(err) => {
                warn!(
                    %err,
                    "gossip sign part1 aborted, failed to serialize existing commitments"
                );
                return;
            }
        };
        let out = GossipMessage {
            session_id: msg.session_id,
            round_kind: RoundKind::SignCommitments,
            threshold: msg.threshold,
            payload,
        };
        let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
        let _ = swarm
            .behaviour_mut()
            .gossipsub
            .publish(topic.clone(), bytes);
        return;
    }

    curr_session
        .private
        .sign_nonces
        .insert(peer_identifier, nonces);
    curr_session
        .public
        .signing_commitments
        .insert(peer_identifier, commitments);

    let payload = match commitments.serialize() {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part1 aborted, failed to serialize commitments");
            return;
        }
    };

    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::SignCommitments,
        threshold: msg.threshold,
        payload,
    };

    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
    let _ = swarm
        .behaviour_mut()
        .gossipsub
        .publish(topic.clone(), bytes);
}
