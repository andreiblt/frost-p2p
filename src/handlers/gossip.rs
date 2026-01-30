use libp2p::{
    Swarm,
    gossipsub::{self, Event},
};

use crate::behaviour::FrostBehaviour;

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, event: gossipsub::Event) {
    match event {
        Event::Message {
            propagation_source,
            message_id,
            message,
        } => {}
        Event::Subscribed { peer_id, topic } => {}

        Event::Unsubscribed { peer_id, topic } => {}
        _ => {}
    }
}
