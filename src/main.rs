use std::{error::Error, time::Duration};

use futures::StreamExt;
use libp2p::{Multiaddr, SwarmBuilder, identity::Keypair, noise, swarm::SwarmEvent, tcp, yamux};
use tracing_subscriber::EnvFilter;

use frost::behaviour::{FrostBehaviour, FrostEvent, FrostReq, MessageType};
use frost::handlers::{handle_identify, handle_mdns, handle_ping, handle_request_response};

const LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    let auth_keys = Keypair::generate_ed25519();
    let peer_id = auth_keys.public().to_peer_id();
    println!("peerId: {peer_id}");

    let behaviour = FrostBehaviour::new(&auth_keys)?;

    let mut swarm = SwarmBuilder::with_existing_identity(auth_keys)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| behaviour)?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(u64::MAX)))
        .build();

    swarm.listen_on(LISTEN_ADDR.parse()?)?;

    if let Some(addr) = std::env::args().nth(1) {
        let remote: Multiaddr = addr.parse()?;
        swarm.dial(remote)?;
        println!("Dialed {addr}")
    }

    loop {
        match swarm.select_next_some().await {
            SwarmEvent::Behaviour(FrostEvent::Mdns(event)) => {
                handle_mdns(&mut swarm, event);
            }
            SwarmEvent::Behaviour(FrostEvent::Ping(event)) => handle_ping(event),
            SwarmEvent::Behaviour(FrostEvent::Identify(event)) => handle_identify(event),
            SwarmEvent::Behaviour(FrostEvent::RR(event)) => {
                handle_request_response(&mut swarm, event);
            }
            SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                let req = FrostReq {
                    message_id: format!("Hello from {peer_id}"),
                    protocol_v: "/frost/0.0.1".to_string(),
                    session_id: 0,
                    msg_kind: MessageType::Invite,
                    payload: b"ping".to_vec(),
                };
                swarm.behaviour_mut().rr.send_request(&peer_id, req);
            }
            SwarmEvent::NewListenAddr { address, .. } => {
                println!("Listening on {address:?}")
            }
            _ => {}
        }
    }
}
