use std::collections::{HashMap, HashSet};

use libp2p::{PeerId, Swarm, gossipsub};
use tracing::{info, warn};

use crate::behaviour::{FrostBehaviour, GossipMessage, KeygenInitPayload, RoundKind};
use crate::state::{AppState, SessionState};

use super::utils::get_peer_identifier;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
    propagation_source: PeerId,
    peer_id: PeerId,
) {
    let (min, max) = msg.threshold;
    info!("gossip init: local_peer={peer_id}");

    let init_payload = match serde_json::from_slice::<KeygenInitPayload>(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "init gossip ignored, invalid keygen init payload");
            return;
        }
    };

    if propagation_source != init_payload.initiator {
        warn!("init gossip ignored, sender is not payload initiator");
        return;
    }

    if init_payload.participants.len() != max as usize {
        warn!("init gossip ignored, participant list size does not match max threshold");
        return;
    }

    let unique_participant_count: usize = init_payload
        .participants
        .iter()
        .copied()
        .collect::<HashSet<_>>()
        .len();
    if unique_participant_count != init_payload.participants.len() {
        warn!("init gossip ignored, participant list contains duplicates");
        return;
    }
    if unique_participant_count < min as usize {
        warn!("init gossip ignored, participant list below minimum threshold");
        return;
    }

    if !init_payload.participants.contains(&peer_id) {
        info!("init gossip ignored, local peer not selected for keygen");
        return;
    }

    if state.sessions.contains_key(&msg.session_id) {
        warn!("init gossip ignore, session already exists");
        return;
    }

    let mut participants_keygen = HashMap::new();
    for participant in &init_payload.participants {
        let participant_identifier = match get_peer_identifier(participant, msg.session_id) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part 1 aborted, participant identifier derive failed");
                return;
            }
        };
        participants_keygen.insert(*participant, participant_identifier);
    }
    let current_peer_identifier = match participants_keygen.get(&peer_id) {
        Some(v) => *v,
        None => {
            warn!("part 1 aborted, local peer identifier missing from allowlist");
            return;
        }
    };

    let session = state
        .sessions
        .entry(msg.session_id)
        .or_insert_with(|| SessionState::new((min, max)));

    session.public.initiator = Some(init_payload.initiator);
    session.public.participants_keygen = participants_keygen;

    if session.private.round1_secret.is_some() {
        info!("init gossip ignore, round 1 secret already exists");
        return;
    }

    let (secret_pkg, pub_pkg) = match frost_secp256k1::keys::dkg::part1(
        current_peer_identifier,
        max,
        min,
        frost_secp256k1::rand_core::OsRng,
    ) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part1 aborted, DKG part1 failed");
            return;
        }
    };
    session
        .public
        .participants_keygen
        .entry(peer_id)
        .or_insert(current_peer_identifier);
    session.private.round1_secret = Some(secret_pkg);

    let payload = match pub_pkg.serialize() {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part1 aborted, pub pkg serialize failed");
            return;
        }
    };

    session
        .public
        .round1_pub_pkgs
        .insert(current_peer_identifier, pub_pkg);

    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::KeygenCommit,
        threshold: (min, max),
        payload,
    };

    let bytes = match serde_json::to_vec(&out) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part1 aborted, gossip message serialize failed");
            return;
        }
    };
    let publish_res = swarm
        .behaviour_mut()
        .gossipsub
        .publish(topic.clone(), bytes);

    info!(
        "gossip part1 broadcast: session_id={}, ok={}",
        msg.session_id,
        publish_res.is_ok()
    );
}
