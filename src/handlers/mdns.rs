use libp2p::{Swarm, mdns};

use crate::behaviour::FrostBehaviour;
use crate::registry::PeerRegistry;

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, _registry: &mut PeerRegistry, event: mdns::Event) {
    match event {
        mdns::Event::Discovered(list) => {
            for (peer_id, _) in list {
                println!("Discovered: {peer_id}");
                // registry.upsert_addr(peer_id, addr.clone());
                // swarm.add_peer_address(peer_id, addr.clone());
                // let _ = swarm.dial(addr);
                swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
            }
        }
        mdns::Event::Expired(list) => {
            for (peer_id, addr) in list {
                println!("mDNS expired: {peer_id} @ {addr}");
                // registry.remove_addr(&peer, &addr);
                swarm
                    .behaviour_mut()
                    .gossipsub
                    .remove_explicit_peer(&peer_id);
            }
        }
    }
}
