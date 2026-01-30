use libp2p::identify;

use crate::state::AppState;

pub fn handle(state: &mut AppState, event: identify::Event) {
    match event {
        identify::Event::Received { peer_id, info, .. } => {
            for addr in info.listen_addrs {
                state.registry.upsert_addr(peer_id, addr);
            }
        }
        identify::Event::Sent {
            connection_id,
            peer_id,
        } => {
            println!("Sent identify {connection_id} as {peer_id}");
        }
        identify::Event::Pushed {
            connection_id,
            peer_id,
            info,
        } => {
            println!("Pushed identify {connection_id} as {peer_id}");
            for addr in info.listen_addrs {
                state.registry.upsert_addr(peer_id, addr);
            }
        }
        other => println!("{other:?}"),
    }
}
