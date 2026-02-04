use std::{error::Error, time::Duration};

use libp2p::{
    StreamProtocol, gossipsub, identify,
    identity::Keypair,
    mdns, ping,
    request_response::{self, json},
    swarm::NetworkBehaviour,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const PROTOCOL_VERSION: &str = "/frost/0.0.1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrostReq {
    pub message_id: String,
    pub protocol_v: String,
    pub session_id: Uuid,
    pub msg_kind: MessageType,
    // pub sender_peer_id: PeerId, Not serializable
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum MessageType {
    Invite,
    Round1,
    Round2,
    Close,
    Invalid,

    SignInit,
    SignPart1,
    SignPart2,
    SignAggregate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrostRes {
    pub message_id: String,
    pub ok: bool,
    pub reason: Option<String>,
}

#[derive(NetworkBehaviour)]
#[behaviour(out_event = "FrostEvent")]
pub struct FrostBehaviour {
    pub rr: request_response::json::Behaviour<FrostReq, FrostRes>,
    pub gossipsub: gossipsub::Behaviour,
    pub mdns: mdns::tokio::Behaviour,
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GossipMessage {
    pub session_id: Uuid,
    pub round_kind: RoundKind,
    pub threshold: (u16, u16),
    // pub deadline: Option<Instant>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum RoundKind {
    Init,
    Part1,
    Part2,
    Part3,
    SignInit,
    SignPart1,
    SignPart2,
    Aggregate,
}

// Maybe use identify as Box
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum FrostEvent {
    RR(request_response::Event<FrostReq, FrostRes>),
    Gossipsub(gossipsub::Event),
    Mdns(mdns::Event),
    Identify(identify::Event),
    Ping(ping::Event),
}

impl From<request_response::Event<FrostReq, FrostRes>> for FrostEvent {
    fn from(e: request_response::Event<FrostReq, FrostRes>) -> Self {
        FrostEvent::RR(e)
    }
}

impl From<gossipsub::Event> for FrostEvent {
    fn from(e: gossipsub::Event) -> Self {
        FrostEvent::Gossipsub(e)
    }
}

impl From<mdns::Event> for FrostEvent {
    fn from(e: mdns::Event) -> Self {
        FrostEvent::Mdns(e)
    }
}

impl From<ping::Event> for FrostEvent {
    fn from(e: ping::Event) -> Self {
        FrostEvent::Ping(e)
    }
}

impl From<identify::Event> for FrostEvent {
    fn from(e: identify::Event) -> Self {
        FrostEvent::Identify(e)
    }
}

impl FrostBehaviour {
    pub fn new(keypair: &Keypair) -> Result<Self, Box<dyn Error>> {
        let peer_id = keypair.public().to_peer_id();

        let rr = json::Behaviour::<FrostReq, FrostRes>::new(
            [(
                StreamProtocol::new(PROTOCOL_VERSION),
                request_response::ProtocolSupport::Full,
            )],
            request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
        );

        let message_id_fn = |message: &gossipsub::Message| {
            let mut hasher = Sha256::new();
            hasher.update(&message.data);
            hasher.update(message.topic.to_string());
            let digest = hasher.finalize();
            gossipsub::MessageId::from(digest.to_vec())
        };

        let gossipsub_config = gossipsub::ConfigBuilder::default()
            .validate_messages()
            .message_id_fn(message_id_fn)
            .build()
            .expect("valid gossipsub config");

        let gossipsub = gossipsub::Behaviour::new(
            gossipsub::MessageAuthenticity::Signed(keypair.clone()),
            gossipsub_config,
        )?;

        let mdns = mdns::tokio::Behaviour::new(
            mdns::Config {
                query_interval: Duration::from_secs(5),
                ttl: Duration::from_secs(60),
                ..Default::default()
            },
            peer_id,
        )?;

        let identify = identify::Behaviour::new(identify::Config::new(
            PROTOCOL_VERSION.to_string(),
            keypair.public(),
        ));

        Ok(Self {
            rr,
            gossipsub,
            mdns,
            identify,
            ping: ping::Behaviour::default(),
        })
    }
}
