use libp2p::identify;

pub fn handle(event: identify::Event) {
    match event {
        identify::Event::Sent {
            connection_id,
            peer_id,
        } => {
            println!("Sent identify {connection_id} as {peer_id}");
        }
        identify::Event::Pushed {
            connection_id,
            peer_id,
            ..
        } => {
            println!("Pushed identify {connection_id} as {peer_id}");
        }
        other => println!("{other:?}"),
    }
}
