use frost::behaviour::{FrostBehaviour, FrostEvent, FrostReq, FrostRes, RoundKind};
use futures::StreamExt;
use libp2p::{
    SwarmBuilder, identity::Keypair, noise, request_response, swarm::SwarmEvent, tcp, yamux,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn request_response_roundtrip() {
    if std::env::var("RUN_NETWORK_TESTS").is_err() {
        eprintln!("Skipping network test; set RUN_NETWORK_TESTS=1 to enable");
        return;
    }

    let key_a = Keypair::generate_ed25519();
    let key_b = Keypair::generate_ed25519();

    let behaviour_a = FrostBehaviour::new(&key_a).expect("behaviour a");
    let behaviour_b = FrostBehaviour::new(&key_b).expect("behaviour b");

    let mut swarm_a = SwarmBuilder::with_existing_identity(key_a)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|_| behaviour_a)
        .unwrap()
        .build();

    let mut swarm_b = SwarmBuilder::with_existing_identity(key_b)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|_| behaviour_b)
        .unwrap()
        .build();

    swarm_a
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();

    let mut listen_addr = None;
    let mut dialed = false;
    let mut request_sent = false;
    let mut response_received = false;

    let test = async {
        loop {
            tokio::select! {
                event = swarm_a.select_next_some() => {
                    match event {
                        SwarmEvent::NewListenAddr { address, .. } => {
                            if listen_addr.is_none() {
                                listen_addr = Some(address);
                            }
                        }
                        SwarmEvent::Behaviour(FrostEvent::RR(request_response::Event::Message {
                            message: request_response::Message::Request { channel, request, .. },
                            ..
                        })) => {
                            let res = FrostRes {
                                message_id: request.message_id,
                                ok: true,
                                reason: None,
                            };
                            let _ = swarm_a.behaviour_mut().rr.send_response(channel, res);
                        }
                        _ => {}
                    }
                }
                event = swarm_b.select_next_some() => {
                    match event {
                        SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                            if !request_sent {
                                let req = FrostReq {
                                    message_id: format!("hello-{peer_id}"),
                                    protocol_v: "/frost/0.0.1".to_string(),
                                    session_id: Uuid::new_v4(),
                                    msg_kind: RoundKind::KeygenInvite,
                                    payload: b"ping".to_vec(),
                                };
                                swarm_b.behaviour_mut().rr.send_request(&peer_id, req);
                                request_sent = true;
                            }
                        }
                        SwarmEvent::Behaviour(FrostEvent::RR(request_response::Event::Message {
                            message: request_response::Message::Response { .. },
                            ..
                        })) => {
                            response_received = true;
                            break;
                        }
                        _ => {}
                    }
                }
            }

            if !dialed && let Some(addr) = listen_addr.clone() {
                swarm_b.dial(addr).unwrap();
                dialed = true;
            }
        }
    };

    let result = tokio::time::timeout(Duration::from_secs(10), test).await;
    assert!(result.is_ok(), "timeout waiting for response");
    assert!(response_received, "response not received");
}
