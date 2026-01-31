use libp2p::{Swarm, request_response};
use tracing::{info, warn};

use crate::{
    behaviour::{FrostBehaviour, FrostReq, FrostRes, MessageType, PROTOCOL_VERSION},
    state::{AppState, SessionState},
};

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
                let mut ok = true;
                let mut reason = None;

                if request.msg_kind == MessageType::Round2 {
                    info!("got req with type: Round2");
                    let pkg =
                        frost_secp256k1::keys::dkg::round2::Package::deserialize(&request.payload);

                    match pkg {
                        Ok(pkg) => {
                            let sender_id = frost_secp256k1::Identifier::derive(
                                [
                                    b"frost-id",
                                    request.session_id.to_string().as_bytes(),
                                    peer.to_bytes().as_ref(),
                                ]
                                .concat()
                                .as_slice(),
                            )
                            .ok();

                            if let Some(sender_id) = sender_id {
                                let state = app_state
                                    .sessions
                                    .entry(request.session_id)
                                    .or_insert_with(|| SessionState::new((0, 0))); // threshold should come with the payload

                                state.round2_pub_pkgs.insert(sender_id, pkg);
                            }
                        }
                        Err(err) => {
                            ok = false;
                            reason = Some(err.to_string());
                        }
                    }
                } else {
                    warn!("Err message type");
                }
                let res = FrostRes {
                    message_id: request.message_id.clone(),
                    ok,
                    reason,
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
    if req.protocol_v != PROTOCOL_VERSION {
        return (false, Some("wrong protocol".to_string()));
    }
    if req.payload.is_empty() {
        return (false, Some("no payload".to_string()));
    }
    if req.msg_kind == MessageType::Invalid {
        return (false, Some("invalid msg type".to_string()));
    }

    (true, None)
}
