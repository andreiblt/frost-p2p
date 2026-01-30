use std::{error::Error, time::Duration};

use libp2p::{
    StreamProtocol, gossipsub, identify,
    identity::Keypair,
    mdns, ping,
    request_response::{self, json},
    swarm::NetworkBehaviour,
};
use serde::{Deserialize, Serialize};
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
    Rounr2,
    Close,
    Invalid,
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

        let gossipsub = gossipsub::Behaviour::new(
            gossipsub::MessageAuthenticity::Signed(keypair.clone()),
            gossipsub::Config::default(),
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
