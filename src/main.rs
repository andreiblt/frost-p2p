use std::error::Error;
use std::time::Duration;

use futures::StreamExt;
use libp2p::core::ConnectedPoint;
use libp2p::gossipsub;
use libp2p::{
    Multiaddr, Swarm, SwarmBuilder, identity::Keypair, noise, swarm::SwarmEvent, tcp, yamux,
};
use tokio::time;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use frost::behaviour::{FrostBehaviour, FrostEvent, GossipMessage, KeygenInitPayload, RoundKind};
use frost::handlers::{
    handle_connection_established, handle_gossip, handle_identify, handle_mdns, handle_ping,
    handle_request_response,
};
use frost::state::{AppState, SessionState};
const LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";
const FROST_TOPIC: &str = "frost/dkg-sign";

fn derive_identifier_for_session(
    peer_id: &libp2p::PeerId,
    session_id: Uuid,
) -> Result<frost_secp256k1::Identifier, frost_secp256k1::Error> {
    frost_secp256k1::Identifier::derive(
        [
            b"frost-id",
            session_id.to_string().as_bytes(),
            peer_id.to_bytes().as_ref(),
        ]
        .concat()
        .as_slice(),
    )
}

fn handle_swarm_event(
    swarm: &mut Swarm<FrostBehaviour>,
    app_state: &mut AppState,
    event: SwarmEvent<FrostEvent>,
) {
    match event {
        SwarmEvent::Behaviour(FrostEvent::Mdns(event)) => {
            handle_mdns(swarm, app_state, event);
        }
        SwarmEvent::Behaviour(FrostEvent::Ping(event)) => handle_ping(app_state, event),
        SwarmEvent::Behaviour(FrostEvent::Identify(event)) => {
            handle_identify(app_state, event);
        }
        SwarmEvent::Behaviour(FrostEvent::RR(event)) => {
            handle_request_response(swarm, app_state, event);
        }
        SwarmEvent::Behaviour(FrostEvent::Gossipsub(event)) => {
            handle_gossip(swarm, app_state, event);
        }
        SwarmEvent::ConnectionEstablished {
            peer_id, endpoint, ..
        } => {
            let addr = match endpoint {
                ConnectedPoint::Dialer { address, .. } => address,
                ConnectedPoint::Listener { send_back_addr, .. } => send_back_addr,
            };
            handle_connection_established(app_state, peer_id, addr);
        }
        SwarmEvent::NewListenAddr { address, .. } => {
            println!("Listening on {address:?}")
        }
        _ => {}
    }
}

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

    let threshold = (2u16, 3u16);

    let trigger_init = std::env::var("TRIGGER_INIT").ok().as_deref() == Some("1");
    let min_gossip_peers: usize = threshold.1 as usize;
    let mut pending_init = trigger_init;
    let mut last_sub_count = 0usize;
    let mut init_interval = time::interval(Duration::from_secs(1));

    if let Some(addr) = std::env::args().nth(1) {
        let remote: Multiaddr = addr.parse()?;
        swarm.dial(remote)?;
        println!("Dialed {addr}")
    }

    if pending_init {
        println!("Init pending: waiting for {min_gossip_peers} gossip subscribers");
    }

    loop {
        tokio::select! {
            _ = init_interval.tick(), if pending_init => {
                let sub_count = app_state.gossip_subscribers.len();
                if sub_count != last_sub_count {
                    println!("Init pending: need {min_gossip_peers} peers, have {sub_count}");
                    last_sub_count = sub_count;
                }
                if sub_count >= min_gossip_peers {
                    let session_id = Uuid::new_v4();
                    let mut selected_participants: Vec<_> =
                        app_state.gossip_subscribers.iter().copied().collect();
                    selected_participants.sort_by_key(|peer| peer.to_bytes());
                    selected_participants.truncate(threshold.1 as usize);

                    let mut session = SessionState::new(threshold);
                    session.public.initiator = Some(*swarm.local_peer_id());
                    for participant in &selected_participants {
                        let participant_identifier =
                            match derive_identifier_for_session(participant, session_id) {
                                Ok(v) => v,
                                Err(err) => {
                                    eprintln!(
                                        "Init aborted for session {session_id}: identifier derive failed for participant {participant}: {err}"
                                    );
                                    continue;
                                }
                            };
                        session
                            .public
                            .participants_keygen
                            .insert(*participant, participant_identifier);
                    }
                    if session.public.participants_keygen.len() != threshold.1 as usize {
                        eprintln!(
                            "Init aborted for session {session_id}: participant allowlist incomplete"
                        );
                        continue;
                    }
                    app_state.sessions.insert(session_id, session);
                    let init_payload = KeygenInitPayload {
                        initiator: *swarm.local_peer_id(),
                        participants: selected_participants,
                    };
                    let payload = serde_json::to_vec(&init_payload).expect("encode init payload");

                    let msg = GossipMessage {
                        session_id,
                        round_kind: RoundKind::KeygenInit,
                        threshold,
                        payload,
                    };
                    let bytes = serde_json::to_vec(&msg).expect("encode init gossip msg");
                    if let Err(err) = swarm.behaviour_mut().gossipsub.publish(topic.clone(), bytes) {
                        eprintln!("Init publish failed: {err:?}");
                        app_state.sessions.remove(&session_id);
                    } else {
                        println!("Triggered init session {session_id}");
                        pending_init = false;
                    }
                }
            }
            event = swarm.select_next_some() => {
                handle_swarm_event(&mut swarm, &mut app_state, event);
            }
        }
    }
}
