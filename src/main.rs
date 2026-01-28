use std::{error::Error, time::Duration};

use futures::StreamExt;
use libp2p::{
    identify,
    identity::Keypair,
    mdns,
    noise,
    ping,
    request_response,
    swarm::SwarmEvent,
    tcp,
    yamux,
    Multiaddr,
    SwarmBuilder,
};
use tracing_subscriber::EnvFilter;

use crate::behaviour::{FrostBehaviour, FrostEvent};
use crate::comms::{FrostReq, FrostRes};

const LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";

mod behaviour;
mod comms;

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
            SwarmEvent::Behaviour(FrostEvent::Mdns(mdns::Event::Discovered(list))) => {
                // add to store
                for (id, addr) in list {
                    println!("Discovered: {id}");
                    swarm.add_peer_address(id, addr.clone());
                    let _ = swarm.dial(addr); // good for LAN demos
                }
            }
            SwarmEvent::Behaviour(FrostEvent::Mdns(mdns::Event::Expired(list))) => {
                for (peer, addr) in list {
                    println!("mDNS expired: {peer} @ {addr}");
                    // optionally: if you maintain your own map, remove it here
                }
            }
            SwarmEvent::Behaviour(FrostEvent::Ping(ping::Event {
                peer,
                connection,
                result,
            })) => match result {
                Ok(duration) => {
                    println!("Ping {peer} with {connection}: OK, {duration:?}");
                }
                Err(failure) => {
                    println!("Ping {peer} with {connection}: ERR, {failure}");
                }
            },
            SwarmEvent::Behaviour(FrostEvent::Identify(identify::Event::Sent {
                connection_id,
                peer_id,
            })) => {
                println!("Sent identify {connection_id} as {peer_id}");
            }
            SwarmEvent::Behaviour(FrostEvent::Identify(identify::Event::Pushed {
                connection_id,
                peer_id,
                .. // info
            })) => {
                println!("Pushed identify {connection_id} as {peer_id}");
            }
            SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                let req = FrostReq {
                    message_id: format!("Hello from {peer_id}"),
                    payload: b"ping".to_vec(),
                };
                swarm.behaviour_mut().rr.send_request(&peer_id, req);
            }
            SwarmEvent::Behaviour(FrostEvent::RR(request_response::Event::Message {
                peer,
                message,
            })) => {
                match message {
                    request_response::Message::Request {
                        request_id,
                        request,
                        channel,
                    } => {
                        println!("Got req {request_id} from {peer}");
                        let res = FrostRes {
                            message_id: request.message_id,
                            ok: true,
                            reason: None,
                        };

                        let _ = swarm.behaviour_mut().rr.send_response(channel, res); // handle this
                    }
                    request_response::Message::Response { request_id, .. } => {
                        println!("Got res {request_id} from {peer}");
                    }
                }
            }
            SwarmEvent::NewListenAddr { address, .. } => {
                println!("Listening on {address:?}")
            }
            SwarmEvent::Behaviour(event) => println!("{event:?}"),
            _ => {}
        }
    }
}
