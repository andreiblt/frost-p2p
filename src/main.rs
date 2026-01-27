use futures::StreamExt;
use libp2p::{
    Multiaddr, StreamProtocol, SwarmBuilder, noise,
    request_response::{self, json},
    swarm::SwarmEvent,
    tcp, yamux,
};
use std::{error::Error, time::Duration};
use tracing_subscriber::EnvFilter;

use crate::comms::{CustomReq, CustomRes};

mod comms;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init();

    let rr = json::Behaviour::<CustomReq, CustomRes>::new(
        [(
            StreamProtocol::new("/frost/0.0.1"),
            request_response::ProtocolSupport::Full,
        )],
        request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
    );

    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| rr)?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(u64::MAX)))
        .build();

    swarm.listen_on("/ip4/0.0.0.0/tcp/24915".parse()?)?;

    if let Some(addr) = std::env::args().nth(1) {
        let remote: Multiaddr = addr.parse()?;
        swarm.dial(remote)?;
        println!("Dialed {addr}")
    }

    loop {
        match swarm.select_next_some().await {
            SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                let req = CustomReq {
                    message_id: format!("Hello from {peer_id}"),
                    payload: b"ping".to_vec(),
                };
                swarm.behaviour_mut().send_request(&peer_id, req);
            }
            SwarmEvent::Behaviour(request_response::Event::Message { peer, message }) => {
                match message {
                    request_response::Message::Request {
                        request_id,
                        request,
                        channel,
                    } => {
                        println!("Got req {request_id} from {peer}: {request:?}");
                        let res = CustomRes {
                            message_id: request.message_id,
                            ok: true,
                            reason: None,
                        };

                        let _ = swarm.behaviour_mut().send_response(channel, res); // handle this
                    }
                    request_response::Message::Response {
                        request_id,
                        response,
                    } => {
                        println!("Got res {request_id} from {peer}: {response:?}");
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
