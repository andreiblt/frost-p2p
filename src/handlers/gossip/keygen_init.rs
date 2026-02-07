use libp2p::{PeerId, Swarm, gossipsub};
use tracing::{info, warn};

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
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

    if state.sessions.contains_key(&msg.session_id) {
        warn!("init gossip ignore, session already exists");
        return;
    }

    let session = state
        .sessions
        .entry(msg.session_id)
        .or_insert_with(|| SessionState::new((min, max)));

    if session.public.initiator.is_some() {
        info!("init gossip ignore, round 1 initiator already exists");
        return;
    }

    session.public.initiator = Some(propagation_source);

    if session.private.round1_secret.is_some() {
        info!("init gossip ignore, round 1 secret already exists");
        return;
    }

    let current_peer_identifier = match get_peer_identifier(&peer_id, msg.session_id) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part 1 aborted, peer identifier derive failed");
            return;
        }
    };

    let (secret_pkg, pub_pkg) = match frost_secp256k1::keys::dkg::part1(
        current_peer_identifier,
        max,
        min,
        frost_secp256k1::rand_core::OsRng,
    ) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part1 aborted, dkg part1 failed");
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

    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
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
