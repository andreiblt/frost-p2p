use libp2p::ping;

use crate::state::AppState;

pub fn handle(state: &mut AppState, event: ping::Event) {
    match event.result {
        Ok(duration) => {
            // println!("Ping {} with {}: OK, {duration:?}", event.peer, event.connection);
            state.registry.mark_ping(event.peer, Some(duration));
        }
        Err(failure) => {
            println!(
                "Ping {} with {}: ERR, {failure}",
                event.peer, event.connection
            );
            state.registry.mark_ping(event.peer, None);
        }
    }
}
