use libp2p::{mdns, request_response, swarm::NetworkBehaviour};

use crate::comms::{FrostReq, FrostRes};

#[derive(NetworkBehaviour)]
#[behaviour(out_event = "FrostEvent")]
pub struct FrostBehaviour {
    pub rr: request_response::json::Behaviour<FrostReq, FrostRes>,
    pub mdns: mdns::tokio::Behaviour,
}

#[derive(Debug)]
pub enum FrostEvent {
    RR(request_response::Event<FrostReq, FrostRes>),
    Mdns(mdns::Event),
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
