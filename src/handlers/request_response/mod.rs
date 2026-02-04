mod round2;
mod utils;

use libp2p::request_response;
use libp2p::Swarm;
use tracing::{info, warn};

use crate::behaviour::{FrostBehaviour, FrostReq, FrostRes};
use crate::state::AppState;

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    app_state: &mut AppState,
    event: request_response::Event<FrostReq, FrostRes>,
) {
    match event {
        request_response::Event::Message { peer, message } => match message {
            request_response::Message::Request {
                request, channel, ..
            } => {
                info!("got req");
                let res = round2::handle_request(swarm, app_state, peer, request);
                let _ = swarm.behaviour_mut().rr.send_response(channel, res);
            }
            request_response::Message::Response { request_id, .. } => {
                println!("Got res {request_id} from {peer}");
            }
        },
        other => println!("{other:?}"),
    }
}

pub fn build_response(request: &FrostReq) -> FrostRes {
    let (ok, reason) = validate_req(request);
    FrostRes {
        message_id: request.message_id.clone(),
        ok,
        reason,
    }
}

pub fn validate_req(req: &FrostReq) -> (bool, Option<String>) {
    // if message_id already exists
    if req.protocol_v != crate::behaviour::PROTOCOL_VERSION {
        return (false, Some("wrong protocol".to_string()));
    }
    if req.payload.is_empty() {
        return (false, Some("no payload".to_string()));
    }
    if req.msg_kind == crate::behaviour::MessageType::Invalid {
        return (false, Some("invalid msg type".to_string()));
    }

    (true, None)
}
