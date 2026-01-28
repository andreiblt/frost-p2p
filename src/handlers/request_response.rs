use libp2p::{Swarm, request_response};

use crate::behaviour::{FrostBehaviour, FrostReq, FrostRes};

pub fn handle(
    swarm: &mut Swarm<FrostBehaviour>,
    event: request_response::Event<FrostReq, FrostRes>,
) {
    match event {
        request_response::Event::Message { peer, message } => match message {
            request_response::Message::Request {
                request_id,
                request,
                channel,
            } => {
                println!("Got req {request_id} from {peer}");
                let res = build_response(&request);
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
    FrostRes {
        message_id: request.message_id.clone(),
        ok: true,
        reason: None,
    }
}
