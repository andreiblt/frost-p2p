use libp2p::{Swarm, mdns};

use crate::behaviour::FrostBehaviour;
use crate::state::AppState;

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, _state: &mut AppState, event: mdns::Event) {
    match event {
        mdns::Event::Discovered(list) => {
            for (peer_id, addr) in list {
                swarm.add_peer_address(peer_id, addr.clone());
                let _ = swarm.dial(addr);
            }
        }
        mdns::Event::Expired(list) => {
            for (peer_id, _) in list {
                swarm
                    .behaviour_mut()
                    .gossipsub
                    .remove_explicit_peer(&peer_id);
            }
        }
    }
}
