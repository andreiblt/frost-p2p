use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::AppState;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
    local_peer: PeerId,
    propagation_source: PeerId,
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

    let commitments = match frost_secp256k1::round1::SigningCommitments::deserialize(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip sign part2 aborted, failed to deserialize commitments");
            return;
        }
    };

    let propagation_source_identifier = match curr_session
        .public
        .participants_keysign
        .get(&propagation_source)
    {
        Some(v) => v,
        None => {
            warn!("gossip sign part2 aborted, participant not found in keysign participants");
            return;
        }
    };

    curr_session
        .public
        .signing_commitments
        .entry(*propagation_source_identifier)
        .or_insert(commitments);

    if curr_session.public.signing_commitments.len()
        != curr_session.public.participants_keygen.len()
    {
        warn!(
            "gossip sign part2 waiting for more commitments: {}/{} collected",
            curr_session.public.signing_commitments.len(),
            curr_session.public.participants_keygen.len()
        );
        return;
    }

    let signing_message = match &curr_session.public.signing_message {
        Some(v) => v,
        None => {
            warn!("gossip sign part2 aborted, signing message not set");
            return;
        }
    };
    let signing_package = frost_secp256k1::SigningPackage::new(
        curr_session.public.signing_commitments.clone(),
        signing_message,
    );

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
