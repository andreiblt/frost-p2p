use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, KeygenFinalizePayload, RoundKind};
use crate::state::AppState;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
    sender_peer: PeerId,
    local_peer: PeerId,
) {
    let finalize_payload = if msg.payload.is_empty() {
        None
    } else {
        match serde_json::from_slice::<KeygenFinalizePayload>(&msg.payload) {
            Ok(v) => Some(v),
            Err(err) => {
                warn!(%err, "gossip part3 aborted, invalid finalize payload");
                return;
            }
        }
    };
    let curr_session = match state.sessions.get_mut(&msg.session_id) {
        Some(v) => v,
        None => {
            warn!("gossip part3 aborted, session not found");
            return;
        }
    };

    if let Some(finalize_payload) = finalize_payload {
        if !curr_session
            .public
            .participants_keygen
            .contains_key(&sender_peer)
        {
            warn!("gossip part3 aborted, finalize sender not in keygen participants");
            return;
        }

        if finalize_payload.participants_keygen.len()
            != curr_session.public.participants_keygen.len()
        {
            warn!("gossip part3 aborted, finalize participant set size mismatch");
            return;
        }

        if let Some(existing_initiator) = curr_session.public.initiator {
            if existing_initiator != finalize_payload.initiator {
                warn!("gossip part3 aborted, finalize initiator mismatch");
                return;
            }
        } else {
            curr_session.public.initiator = Some(finalize_payload.initiator);
        }

        for (peer, identifier) in &curr_session.public.participants_keygen {
            let incoming_identifier = match finalize_payload.participants_keygen.get(peer) {
                Some(v) => v,
                None => {
                    warn!("gossip part3 aborted, finalize payload missing known participant");
                    return;
                }
            };
            if incoming_identifier != identifier {
                warn!("gossip part3 aborted, finalize participant identifier mismatch");
                return;
            }
        }

        if let Some(existing_public_key_package) = &curr_session.public.public_key_package {
            if existing_public_key_package != &finalize_payload.public_key_package {
                warn!("gossip part3 aborted, finalize public key package mismatch");
                return;
            }
        } else {
            curr_session.public.public_key_package = Some(finalize_payload.public_key_package);
        }
    } else if curr_session.public.initiator.is_none() {
        warn!("gossip part3 aborted, initiator not set");
        return;
    }

    let initiator = match curr_session.public.initiator {
        Some(v) => v,
        None => {
            warn!("gossip part3 aborted, initiator not set");
            return;
        }
    };

    if local_peer != initiator {
        return;
    }

    let participant_identifier = match curr_session.public.participants_keygen.get(&sender_peer) {
        Some(v) => v,
        None => {
            warn!("gossip part3 aborted, participant not found in keygen participants");
            return;
        }
    };

    curr_session
        .public
        .participants_keysign
        .insert(sender_peer, *participant_identifier);

    if curr_session.public.participants_keysign.len()
        != curr_session.public.participants_keygen.len()
    {
        return;
    }

    let signing_message = match curr_session.public.signing_message.clone() {
        Some(v) => v,
        None => {
            let env_message = std::env::var("SIGN_MESSAGE").ok();
            let Some(env_message) = env_message else {
                warn!("gossip sign init skipped: signing message not set (set SIGN_MESSAGE)");
                return;
            };
            let bytes = env_message.into_bytes();
            curr_session.public.signing_message = Some(bytes.clone());
            bytes
        }
    };

    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::SignInit,
        threshold: msg.threshold,
        payload: signing_message,
    };
    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
    let _ = swarm
        .behaviour_mut()
        .gossipsub
        .publish(topic.clone(), bytes);
}
