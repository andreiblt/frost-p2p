use libp2p::{Multiaddr, PeerId};

use crate::state::AppState;

pub fn handle(state: &mut AppState, peer_id: PeerId, addr: Multiaddr) {
    state.registry.upsert_addr(peer_id, addr);
}
