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
                let res = FrostRes {
                    message_id: request.message_id,
                    ok: true,
                    reason: None,
                };

                let _ = swarm.behaviour_mut().rr.send_response(channel, res);
            }
            request_response::Message::Response { request_id, .. } => {
                println!("Got res {request_id} from {peer}");
            }
        },
        other => println!("{other:?}"),
    }
}
