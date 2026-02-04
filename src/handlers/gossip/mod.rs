mod aggregate;
mod init;
mod part1;
mod part3;
mod sign_init;
mod sign_part1;
mod sign_part2;
mod utils;

use libp2p::Swarm;
use libp2p::gossipsub::{self, Event};
use tracing::{info, warn};

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::AppState;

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
                let local_peer = *swarm.local_peer_id();
                match msg.round_kind {
                    RoundKind::Init => {
                        init::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            propagation_source,
                            local_peer,
                        );
                    }
                    RoundKind::Part1 => {
                        let sender_peer = message.source.unwrap_or(propagation_source);
                        part1::handle(swarm, state, &msg, sender_peer);
                    }
                    RoundKind::Part3 => {
                        part3::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            propagation_source,
                            local_peer,
                        );
                    }
                    RoundKind::SignInit => {
                        sign_init::handle(swarm, state, &msg, &message.topic, local_peer);
                    }
                    RoundKind::SignPart1 => {
                        sign_part1::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            local_peer,
                            propagation_source,
                        );
                    }
                    RoundKind::SignPart2 => {
                        sign_part2::handle(swarm, state, &msg, message.topic, local_peer);
                    }
                    RoundKind::Aggregate => {
                        aggregate::handle(swarm, state, &msg, propagation_source, local_peer);
                    }
                    _ => {}
                }
            } else {
                warn!("gossip decode failed: invalid message payload");
            }
        }
        Event::Subscribed { peer_id, topic } => {
            info!("gossip subscribed: {peer_id} on {topic}");
            if peer_id != *swarm.local_peer_id() {
                state.gossip_subscribers.insert(peer_id);
            }
        }
        Event::Unsubscribed { peer_id, topic } => {
            info!("gossip unsubscribed: {peer_id} on {topic}");
            state.gossip_subscribers.remove(&peer_id);
        }
        _ => {}
    }
}
