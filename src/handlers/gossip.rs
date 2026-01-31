use frost_secp256k1::rand_core;
use libp2p::{
    PeerId, Swarm,
    gossipsub::{self, Event},
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::behaviour::{
    FrostBehaviour, FrostReq, GossipMessage, MessageType, PROTOCOL_VERSION, RoundKind,
};
use crate::state::{AppState, SessionState};

fn get_peer_identifier(
    peer_id: &PeerId,
    session_id: Uuid,
) -> Result<frost_secp256k1::Identifier, frost_secp256k1::Error> {
    frost_secp256k1::Identifier::derive(
        [
            b"frost-id",
            session_id.to_string().as_bytes(),
            peer_id.to_bytes().as_ref(),
        ]
        .concat()
        .as_slice(),
    )
}

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, state: &mut AppState, event: gossipsub::Event) {
    match event {
        Event::Message {
            propagation_source,
            message_id: _message_id,
            message,
        } => {
            info!(
                "gossip msg from {propagation_source} on {:?}, {} bytes",
                message.topic,
                message.data.len()
            );
            if let Ok(msg) = serde_json::from_slice::<GossipMessage>(&message.data) {
                info!(
                    "gossip decoded: session_id={}, round={:?}, threshold={:?}",
                    msg.session_id, msg.round_kind, msg.threshold
                );
                let peer_id = *swarm.local_peer_id();
                match msg.round_kind {
                    RoundKind::Init => {
                        let (min, max) = msg.threshold;
                        info!("gossip init: local_peer={peer_id}");
                        let session = state
                            .sessions
                            .entry(msg.session_id)
                            .or_insert_with(|| SessionState::new((min, max)));

                        if session.round1_secret.is_some() {
                            info!("gossip ignore, round 1 secret already exists");
                            return;
                        }

                        let current_peer_identifier =
                            match get_peer_identifier(&peer_id, msg.session_id) {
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
                            rand_core::OsRng,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "part1 aborted, dkg part1 failed");
                                return;
                            }
                        };
                        session
                            .participants
                            .entry(peer_id)
                            .or_insert(current_peer_identifier);
                        session.round1_secret = Some(secret_pkg);

                        let payload = pub_pkg.serialize().expect("serialize round 1 pkg");
                        session
                            .round1_pub_pkgs
                            .insert(current_peer_identifier, pub_pkg);
                        let out = GossipMessage {
                            session_id: msg.session_id,
                            round_kind: RoundKind::Part1,
                            threshold: (min, max),
                            payload,
                        };
                        let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
                        let publish_res = swarm
                            .behaviour_mut()
                            .gossipsub
                            .publish(message.topic, bytes);

                        info!(
                            "gossip part1 broadcast: session_id={}, ok={}",
                            msg.session_id,
                            publish_res.is_ok()
                        );
                    }
                    RoundKind::Part1 => {
                        let sender_peer = message.source.unwrap_or(propagation_source);
                        info!("gossip part1 received from {sender_peer}");
                        let sender_identifier =
                            match get_peer_identifier(&sender_peer, msg.session_id) {
                                Ok(v) => v,
                                Err(err) => {
                                    warn!(%err, "part 1 aborted, peer identifier derive failed");
                                    return;
                                }
                            };
                        let incoming_package =
                            match frost_secp256k1::keys::dkg::round1::Package::deserialize(
                                &msg.payload,
                            ) {
                                Ok(v) => v,
                                Err(err) => {
                                    warn!(%err, "part1 aborted, failed to deserialize incoming package");
                                    return;
                                }
                            };

                        let session = state
                            .sessions
                            .entry(msg.session_id)
                            .or_insert_with(|| SessionState::new(msg.threshold));
                        session
                            .participants
                            .entry(sender_peer)
                            .or_insert(sender_identifier);
                        session
                            .round1_pub_pkgs
                            .entry(sender_identifier)
                            .or_insert(incoming_package);
                        info!(
                            "gossip part1 stored: session_id={}, total_pkgs={}",
                            msg.session_id,
                            session.round1_pub_pkgs.len()
                        );

                        // part2
                        let (_, max) = msg.threshold;
                        if session.round1_pub_pkgs.len() == max as usize {
                            info!("gossip part2 trigger: session_id={}", msg.session_id);
                            if let Some(cur_session) = state.sessions.get(&msg.session_id) {
                                let part2_pkgs = &cur_session.round2_pub_pkgs;
                                info!(
                                    "gossip part2 send: recipients={}, participants={}",
                                    part2_pkgs.len(),
                                    cur_session.participants.len()
                                );

                                for (recipient_id, pkg) in part2_pkgs {
                                    if let Some(peer_id) =
                                        cur_session.participants.iter().find_map(|(peer_id, id)| {
                                            (id == recipient_id).then_some(*peer_id)
                                        })
                                    {
                                        if let Ok(payload) = pkg.serialize() {
                                            let req = FrostReq {
                                                message_id: format!("r2-{}", msg.session_id),
                                                protocol_v: PROTOCOL_VERSION.to_string(),
                                                session_id: msg.session_id,
                                                msg_kind: MessageType::Round2,
                                                payload,
                                            };

                                            let req_id = swarm
                                                .behaviour_mut()
                                                .rr
                                                .send_request(&peer_id, req);
                                            info!(
                                                "gossip part2 sent: session_id={}, to={}, req_id={:?}",
                                                msg.session_id, peer_id, req_id
                                            );
                                        } else {
                                            warn!(
                                                "gossip part2 skipped: failed to serialize package"
                                            );
                                        }
                                    }
                                }
                            } else {
                                warn!("gossip part2 ignored: no available session");
                            }
                        }
                    }
                    RoundKind::Part2 => {
                        info!("gossip part2 trigger: session_id={}", msg.session_id);
                        if let Some(cur_session) = state.sessions.get(&msg.session_id) {
                            let part2_pkgs = &cur_session.round2_pub_pkgs;
                            info!(
                                "gossip part2 send: recipients={}, participants={}",
                                part2_pkgs.len(),
                                cur_session.participants.len()
                            );

                            for (recipient_id, pkg) in part2_pkgs {
                                if let Some(peer_id) =
                                    cur_session.participants.iter().find_map(|(peer_id, id)| {
                                        (id == recipient_id).then_some(*peer_id)
                                    })
                                {
                                    if let Ok(payload) = pkg.serialize() {
                                        let req = FrostReq {
                                            message_id: format!("r2-{}", msg.session_id),
                                            protocol_v: PROTOCOL_VERSION.to_string(),
                                            session_id: msg.session_id,
                                            msg_kind: MessageType::Round2,
                                            payload,
                                        };

                                        let req_id =
                                            swarm.behaviour_mut().rr.send_request(&peer_id, req);
                                        info!(
                                            "gossip part2 sent: session_id={}, to={}, req_id={:?}",
                                            msg.session_id, peer_id, req_id
                                        );
                                    } else {
                                        warn!("gossip part2 skipped: failed to serialize package");
                                    }
                                }
                            }
                        } else {
                            warn!("gossip part2 ignored: no available session");
                        }
                    }
                    RoundKind::Part3 => {}
                    _ => {}
                }
            } else {
                warn!("gossip decode failed: invalid message payload");
            }
        }
        Event::Subscribed { peer_id, topic } => {
            info!("gossip subscribed: {peer_id} on {topic}");
        }
        Event::Unsubscribed { peer_id, topic } => {
            info!("gossip unsubscribed: {peer_id} on {topic}");
        }
        _ => {}
    }
}
