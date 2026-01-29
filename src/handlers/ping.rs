use libp2p::ping;

use crate::registry::PeerRegistry;

pub fn handle(registry: &mut PeerRegistry, event: ping::Event) {
    match event.result {
        Ok(duration) => {
            println!("Ping {} with {}: OK, {duration:?}", event.peer, event.connection);
            registry.mark_ping(event.peer, Some(duration));
        }
        Err(failure) => {
            println!("Ping {} with {}: ERR, {failure}", event.peer, event.connection);
            registry.mark_ping(event.peer, None);
        }
    }
}
