use libp2p::{identify, mdns, ping, request_response, swarm::NetworkBehaviour};

use crate::comms::{FrostReq, FrostRes};

#[derive(NetworkBehaviour)]
#[behaviour(out_event = "FrostEvent")]
pub struct FrostBehaviour {
    pub rr: request_response::json::Behaviour<FrostReq, FrostRes>,
    pub mdns: mdns::tokio::Behaviour,
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
}

#[derive(Debug)]
pub enum FrostEvent {
    RR(request_response::Event<FrostReq, FrostRes>),
    Mdns(mdns::Event),
    Identify(identify::Event),
    Ping(ping::Event),
}

impl From<request_response::Event<FrostReq, FrostRes>> for FrostEvent {
    fn from(e: request_response::Event<FrostReq, FrostRes>) -> Self {
        FrostEvent::RR(e)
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
