use libp2p::{mdns, Swarm};

use crate::behaviour::FrostBehaviour;
use crate::registry::PeerRegistry;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    registry: &mut PeerRegistry,
    event: mdns::Event,
) {
    match event {
        mdns::Event::Discovered(list) => {
            for (peer_id, addr) in list {
                println!("Discovered: {peer_id}");
                registry.upsert_addr(peer_id, addr.clone());
                swarm.add_peer_address(peer_id, addr.clone());
                let _ = swarm.dial(addr);
            }
        }
        mdns::Event::Expired(list) => {
            for (peer, addr) in list {
                println!("mDNS expired: {peer} @ {addr}");
                registry.remove_addr(&peer, &addr);
            }
        }
    }
}
