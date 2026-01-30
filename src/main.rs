use std::error::Error;
use std::time::Duration;

use futures::StreamExt;
use libp2p::core::ConnectedPoint;
use libp2p::gossipsub;
use libp2p::{Multiaddr, SwarmBuilder, identity::Keypair, noise, swarm::SwarmEvent, tcp, yamux};
use tracing_subscriber::EnvFilter;

use frost::behaviour::{FrostBehaviour, FrostEvent};
use frost::handlers::{
    handle_connection_established, handle_gossip, handle_identify, handle_mdns, handle_ping,
    handle_request_response,
};
use frost::state::AppState;
const LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
const FROST_TOPIC: &str = "frost/key-exchange";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    let auth_keys = Keypair::generate_ed25519();
    let peer_id = auth_keys.public().to_peer_id();
    println!("peerId: {peer_id}");

    let behaviour = FrostBehaviour::new(&auth_keys)?;
    let mut app_state = AppState::new();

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

    let topic = gossipsub::IdentTopic::new(FROST_TOPIC);
    swarm.behaviour_mut().gossipsub.subscribe(&topic)?;
    swarm.listen_on(LISTEN_ADDR.parse()?)?;

    if let Some(addr) = std::env::args().nth(1) {
        let remote: Multiaddr = addr.parse()?;
        swarm.dial(remote)?;
        println!("Dialed {addr}")
    }

    loop {
        match swarm.select_next_some().await {
            SwarmEvent::Behaviour(FrostEvent::Mdns(event)) => {
                handle_mdns(&mut swarm, &mut app_state, event);
            }
            SwarmEvent::Behaviour(FrostEvent::Ping(event)) => handle_ping(&mut app_state, event),
            SwarmEvent::Behaviour(FrostEvent::Identify(event)) => {
                handle_identify(&mut app_state, event);
            }
            SwarmEvent::Behaviour(FrostEvent::RR(event)) => {
                handle_request_response(&mut swarm, event);
            }
            SwarmEvent::Behaviour(FrostEvent::Gossipsub(event)) => {
                handle_gossip(&mut swarm, &mut app_state, event);
            }
            SwarmEvent::ConnectionEstablished {
                peer_id, endpoint, ..
            } => {
                let addr = match endpoint {
                    ConnectedPoint::Dialer { address, .. } => address,
                    ConnectedPoint::Listener { send_back_addr, .. } => send_back_addr,
                };
                handle_connection_established(&mut app_state, peer_id, addr);
            }
            SwarmEvent::NewListenAddr { address, .. } => {
                println!("Listening on {address:?}")
            }
            _ => {}
        }
    }
}
