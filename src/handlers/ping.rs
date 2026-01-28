use libp2p::ping;

pub fn handle(event: ping::Event) {
    match event.result {
        Ok(duration) => {
            println!("Ping {} with {}: OK, {duration:?}", event.peer, event.connection);
        }
        Err(failure) => {
            println!("Ping {} with {}: ERR, {failure}", event.peer, event.connection);
        }
    }
}
