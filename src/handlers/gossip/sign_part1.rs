use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::AppState;

use super::utils::decode_commitments;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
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
    if local_peer != initiator {
        warn!(
            "gossip sign part2 ignored, only the initiator can collect commitments and build signing package"
        );
        return;
    }
    let commitments_map = match decode_commitments(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part2 aborted, failed to deserialize commitments map");
            return;
        }
    };

    // TODO: add message to state
    let signing_package = frost_secp256k1::SigningPackage::new(commitments_map, b"message");

    let payload = match signing_package.serialize() {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part2 aborted, failed to serialize signing package");
            return;
        }
    };

    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::SignPart2,
        threshold: msg.threshold,
        payload,
    };

    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
    let _ = swarm
        .behaviour_mut()
        .gossipsub
        .publish(topic.clone(), bytes);
}
