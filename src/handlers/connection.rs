use libp2p::{Multiaddr, PeerId};

use crate::registry::PeerRegistry;

pub fn handle(registry: &mut PeerRegistry, peer_id: PeerId, addr: Multiaddr) {
    registry.upsert_addr(peer_id, addr);
}
