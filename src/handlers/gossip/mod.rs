mod aggregate;
mod keygen_commit;
mod keygen_finalize;
mod keygen_init;
mod keysign_commit;
mod keysign_init;
mod keysign_share;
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
            message,
            ..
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
                let sender_peer = message.source.unwrap_or(propagation_source);
                let local_peer = *swarm.local_peer_id();
                match msg.round_kind {
                    RoundKind::KeygenInit => {
                        keygen_init::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            sender_peer,
                            local_peer,
                        );
                    }
                    RoundKind::KeygenCommit => {
                        keygen_commit::handle(swarm, state, &msg, sender_peer);
                    }
                    RoundKind::KeygenFinalize => {
                        keygen_finalize::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            sender_peer,
                            local_peer,
                        );
                    }
                    RoundKind::SignInit => {
                        keysign_init::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            sender_peer,
                            local_peer,
                        );
                    }
                    RoundKind::SignCommitments => {
                        keysign_commit::handle(
                            swarm,
                            state,
                            &msg,
                            &message.topic,
                            sender_peer,
                            local_peer,
                        );
                    }
                    RoundKind::SignShares => {
                        keysign_share::handle(
                            swarm,
                            state,
                            &msg,
                            message.topic,
                            sender_peer,
                            local_peer,
                        );
                    }
                    RoundKind::SignAggregate => {
                        aggregate::handle(state, &msg, sender_peer, local_peer);
                    }
                    _ => {
                        warn!("gossip handle aborted: unsupported round kind");
                    }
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
