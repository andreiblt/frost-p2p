use libp2p::{PeerId, Swarm, gossipsub};
use tracing::warn;

use crate::behaviour::{FrostBehaviour, GossipMessage, RoundKind};
use crate::state::{AppState, PublicSessionState, SessionState};

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: &gossipsub::TopicHash,
    propagation_source: PeerId,
    local_peer: PeerId,
) {
    let deserialized_session = match serde_json::from_slice::<PublicSessionState>(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "gossip part3 aborted, failed to incoming deserialize session state");
            return;
        }
    };

    let curr_session = state
        .sessions
        .entry(msg.session_id)
        .or_insert_with(|| SessionState {
            public: deserialized_session.clone(),
            private: Default::default(),
        });

    let initiator = match curr_session.public.initiator {
        Some(v) => v,
        None => {
            warn!("gossip part3 aborted, initiator not set");
            return;
        }
    };

    if local_peer == initiator {
        let participant_identifier = match curr_session
            .public
            .participants_keygen
            .get(&propagation_source)
        {
            Some(v) => v,
            None => {
                warn!("gossip part3 aborted, participant not found in keygen participants");
                return;
            }
        };

        curr_session
            .public
            .participants_keysign
            .insert(propagation_source, *participant_identifier);

        if curr_session.public.participants_keysign.len()
            != curr_session.public.participants_keygen.len()
        {
            return;
        }

        let out = GossipMessage {
            session_id: msg.session_id,
            round_kind: RoundKind::SignInit,
            threshold: msg.threshold,
            payload: vec![],
        };
        let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
        let _ = swarm
            .behaviour_mut()
            .gossipsub
            .publish(topic.clone(), bytes);
    }
}
