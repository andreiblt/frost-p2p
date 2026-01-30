use frost_secp256k1::rand_core;
use libp2p::{
    Swarm,
    gossipsub::{self, Event},
};

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::{AppState, SessionState};

// message
// part1 => save secret1, send pub1
// part 2 => use [pub1] + secret1
//

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, state: &mut AppState, event: gossipsub::Event) {
    match event {
        Event::Message {
            propagation_source,
            message_id,
            message,
        } => {
            if let Ok(msg) = serde_json::from_slice::<GossipMessage>(&message.data) {
                match msg.round_kind {
                    RoundKind::Part1 => {
                        let peer_id = swarm.local_peer_id();
                        let (min, max) = msg.threshold;
                        if let Ok(identifier) = frost_secp256k1::Identifier::derive(
                            [
                                b"frost-id",
                                msg.session_id.to_string().as_bytes(),
                                peer_id.to_bytes().as_ref(),
                            ]
                            .concat()
                            .as_slice(),
                        ) && let Ok((secret_pkg, pkg)) = frost_secp256k1::keys::dkg::part1(
                            identifier,
                            max,
                            min,
                            rand_core::OsRng,
                        ) {
                            let session = state
                                .sessions
                                .entry(msg.session_id)
                                .or_insert_with(|| SessionState::new((min, max)));
                            session.participants.entry(*peer_id).or_insert(identifier);
                            if session.round1_secret.is_none() {
                                session.round1_secret = Some(secret_pkg);
                            }
                            let payload = pkg.serialize().expect("serialize round 1 pkg");
                            session.round1_pkgs.insert(identifier, pkg);
                            let out = GossipMessage {
                                session_id: msg.session_id,
                                round_kind: RoundKind::Part1,
                                threshold: (min, max),
                                payload,
                            };
                            let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
                            let _ = swarm
                                .behaviour_mut()
                                .gossipsub
                                .publish(message.topic, bytes);
                        }
                    }
                    RoundKind::Part2 => {
                        // deserialize the payload to get pub pkgs from participants
                    }
                    RoundKind::Part3 => {}
                    _ => {}
                }
            }
        }
        Event::Subscribed { peer_id, topic } => {
            // joined topic
        }
        Event::Unsubscribed { peer_id, topic } => {
            // left topic
        }
        _ => {}
    }
}
