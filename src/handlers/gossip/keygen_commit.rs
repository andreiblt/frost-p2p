use std::collections::BTreeMap;

use libp2p::{PeerId, Swarm};
use tracing::{info, warn};

use crate::behaviour::{FrostBehaviour, FrostReq, GossipMessage, PROTOCOL_VERSION, RoundKind};
use crate::state::AppState;

use super::utils::get_peer_identifier;

fn send_round2_packages(
    swarm: &mut Swarm<FrostBehaviour>,
    session_id: uuid::Uuid,
    session: &crate::state::SessionState,
    outgoing: &BTreeMap<frost_secp256k1::Identifier, frost_secp256k1::keys::dkg::round2::Package>,
) {
    let part2_pkgs = outgoing;
    info!(
        "gossip part2 send: recipients={}, participants={}",
        part2_pkgs.len(),
        session.public.participants_keygen.len()
    );

    for (recipient_id, pkg) in part2_pkgs {
        let peer_id = match session
            .public
            .participants_keygen
            .iter()
            .find_map(|(peer_id, id)| (id == recipient_id).then_some(*peer_id))
        {
            Some(v) => v,
            None => {
                warn!(
                    "gossip part2 skipped: no peer found for recipient identifier {:?}",
                    recipient_id
                );
                continue;
            }
        };

        let payload = match pkg.serialize() {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "gossip part2 skipped: failed to serialize package");
                continue;
            }
        };

        let req = FrostReq {
            message_id: format!("r2-{}", session_id),
            protocol_v: PROTOCOL_VERSION.to_string(),
            session_id,
            msg_kind: RoundKind::KeygenShare,
            payload,
        };

        let req_id = swarm.behaviour_mut().rr.send_request(&peer_id, req);
        info!(
            "gossip part2 sent: session_id={}, to={}, req_id={:?}",
            session_id, peer_id, req_id
        );
    }
}

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    sender_peer: PeerId,
) {
    info!("gossip part1 received from {sender_peer}");
    let sender_identifier = match get_peer_identifier(&sender_peer, msg.session_id) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part 1 aborted, peer identifier derive failed");
            return;
        }
    };
    let incoming_package =
        match frost_secp256k1::keys::dkg::round1::Package::deserialize(&msg.payload) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part1 aborted, failed to deserialize incoming package");
                return;
            }
        };

    let session = match state.sessions.get_mut(&msg.session_id) {
        Some(v) => v,
        None => {
            warn!("ERR, no available session");
            return;
        }
    };

    let expected_sender_identifier = match session.public.participants_keygen.get(&sender_peer) {
        Some(v) => *v,
        None => {
            warn!("part1 aborted, sender not in keygen participant allowlist");
            return;
        }
    };

    if expected_sender_identifier != sender_identifier {
        warn!("part1 aborted, sender identifier mismatch");
        return;
    }

    session
        .public
        .round1_pub_pkgs
        .entry(sender_identifier)
        .or_insert(incoming_package);

    info!(
        "gossip part1 stored: session_id={}, total_pkgs={}",
        msg.session_id,
        session.public.round1_pub_pkgs.len()
    );

    let (_, max) = msg.threshold;
    if session.public.round1_pub_pkgs.len() == max as usize
        && session.private.round2_secret.is_none()
        && session.private.round1_secret.is_some()
    {
        let local_identifier = match get_peer_identifier(swarm.local_peer_id(), msg.session_id) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part2 skipped, local identifier derive failed");
                return;
            }
        };
        let round1_others: BTreeMap<_, _> = session
            .public
            .round1_pub_pkgs
            .iter()
            .filter(|(id, _)| **id != local_identifier)
            .map(|(id, pkg)| (*id, pkg.clone()))
            .collect();
        let expected = max.saturating_sub(1) as usize;
        if round1_others.len() != expected {
            warn!(
                "gossip part2 skipped: expected {expected} round1 packages, got {}",
                round1_others.len()
            );
            return;
        }
        let round1_secret = match session.private.round1_secret.take() {
            Some(v) => v,
            None => {
                warn!("gossip part2 skipped: missing round1 secret");
                return;
            }
        };
        let (round2_secret, round2_pkgs) =
            match frost_secp256k1::keys::dkg::part2(round1_secret, &round1_others) {
                Ok(v) => v,
                Err(err) => {
                    warn!(%err, "part2 aborted, dkg part2 failed");
                    return;
                }
            };
        session.private.round2_secret = Some(round2_secret);
        info!("gossip part2 trigger: session_id={}", msg.session_id);
        send_round2_packages(swarm, msg.session_id, session, &round2_pkgs);
    }
}
