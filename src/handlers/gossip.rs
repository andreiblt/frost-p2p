use frost_secp256k1::rand_core;
use libp2p::{
    PeerId, Swarm,
    gossipsub::{self, Event},
};
use uuid::Uuid;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::{AppState, SessionState};

// message
// part1 => save secret1, send pub1
// part 2 => use [pub1] + secret1
//

fn get_peer_identifier(peer_id: &PeerId, session_id: Uuid) -> Option<frost_secp256k1::Identifier> {
    frost_secp256k1::Identifier::derive(
        [
            b"frost-id",
            session_id.to_string().as_bytes(),
            peer_id.to_bytes().as_ref(),
        ]
        .concat()
        .as_slice(),
    )
    .ok()
}

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, state: &mut AppState, event: gossipsub::Event) {
    match event {
        Event::Message {
            propagation_source,
            message_id: _message_id,
            message,
        } => {
            println!(
                "gossip msg from {propagation_source} on {:?}, {} bytes",
                message.topic,
                message.data.len()
            );
            if let Ok(msg) = serde_json::from_slice::<GossipMessage>(&message.data) {
                println!(
                    "gossip decoded: session_id={}, round={:?}, threshold={:?}",
                    msg.session_id, msg.round_kind, msg.threshold
                );
                match msg.round_kind {
                    RoundKind::Init => {
                        let peer_id = *swarm.local_peer_id();
                        let (min, max) = msg.threshold;
                        println!("gossip init: local_peer={peer_id}");
                        let session = state
                            .sessions
                            .entry(msg.session_id)
                            .or_insert_with(|| SessionState::new((min, max)));
                        if session.round1_secret.is_none()
                            && let Some(current_peer_identifier) =
                                get_peer_identifier(&peer_id, msg.session_id)
                            && let Ok((secret_pkg, pkg)) = frost_secp256k1::keys::dkg::part1(
                                current_peer_identifier,
                                max,
                                min,
                                rand_core::OsRng,
                            )
                        {
                            session
                                .participants
                                .entry(peer_id)
                                .or_insert(current_peer_identifier);
                            session.round1_secret = Some(secret_pkg);

                            let payload = pkg.serialize().expect("serialize round 1 pkg");
                            session.round1_pkgs.insert(current_peer_identifier, pkg);
                            let out = GossipMessage {
                                session_id: msg.session_id,
                                round_kind: RoundKind::Part1,
                                threshold: (min, max),
                                payload,
                            };
                            let bytes = serde_json::to_vec(&out).expect("encode gossip msg");

                            // TODO: treat err
                            let publish_res = swarm
                                .behaviour_mut()
                                .gossipsub
                                .publish(message.topic, bytes);
                            println!(
                                "gossip part1 broadcast: session_id={}, ok={}",
                                msg.session_id,
                                publish_res.is_ok()
                            );
                        } else if session.round1_secret.is_some() {
                            println!("gossip init ignored: round1_secret already set");
                        }
                    }
                    RoundKind::Part1 => {
                        let sender_peer = message.source.unwrap_or(propagation_source);
                        println!("gossip part1 received from {sender_peer}");
                        if let Some(sender_identifier) =
                            get_peer_identifier(&sender_peer, msg.session_id)
                            && let Ok(incoming_package) =
                                frost_secp256k1::keys::dkg::round1::Package::deserialize(
                                    &msg.payload,
                                )
                        {
                            let session = state
                                .sessions
                                .entry(msg.session_id)
                                .or_insert_with(|| SessionState::new(msg.threshold));
                            session
                                .participants
                                .entry(sender_peer)
                                .or_insert(sender_identifier);
                            session
                                .round1_pkgs
                                .entry(sender_identifier)
                                .or_insert(incoming_package);
                            println!(
                                "gossip part1 stored: session_id={}, total_pkgs={}",
                                msg.session_id,
                                session.round1_pkgs.len()
                            );
                        } else {
                            println!("gossip part1 ignored: bad sender id or payload");
                        }
                    }
                    RoundKind::Part2 => {}
                    RoundKind::Part3 => {}
                    _ => {}
                }
            } else {
                println!("gossip decode failed: invalid message payload");
            }
        }
        Event::Subscribed { peer_id, topic } => {
            println!("gossip subscribed: {peer_id} on {topic}");
        }
        Event::Unsubscribed { peer_id, topic } => {
            println!("gossip unsubscribed: {peer_id} on {topic}");
        }
        _ => {}
    }
}
