use std::fs;
use std::path::PathBuf;

use libp2p::{Swarm, gossipsub, request_response};
use tracing::{info, warn};

use crate::{
    behaviour::{
        FrostBehaviour, FrostReq, FrostRes, GossipMessage, MessageType, PROTOCOL_VERSION, RoundKind,
    },
    state::AppState,
};

const FROST_TOPIC: &str = "frost/dkg-sign";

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
                                let session = match app_state.sessions.get_mut(&request.session_id)
                                {
                                    Some(v) => v,
                                    None => {
                                        warn!("ERR, no available session");
                                        return;
                                    }
                                };

                                session.public.round2_pub_pkgs.insert(sender_id, pkg);
                                let (_, max) = session.public.threshold;
                                let expected = max.saturating_sub(1) as usize;

                                if session.public.round2_pub_pkgs.len() == expected {
                                    info!(
                                        "gossip part3 trigger: session_id={}",
                                        request.session_id
                                    );
                                    let local_id = frost_secp256k1::Identifier::derive(
                                        [
                                            b"frost-id",
                                            request.session_id.to_string().as_bytes(),
                                            swarm.local_peer_id().to_bytes().as_ref(),
                                        ]
                                        .concat()
                                        .as_slice(),
                                    )
                                    .ok();
                                    let round1_pkgs = match local_id {
                                        Some(local_id) => session
                                            .public
                                            .round1_pub_pkgs
                                            .iter()
                                            .filter(|(id, _)| **id != local_id)
                                            .map(|(id, pkg)| (*id, pkg.clone()))
                                            .collect(),
                                        None => {
                                            warn!("part3 skipped: local identifier derive failed");
                                            return;
                                        }
                                    };
                                    let round2_pkgs = &session.public.round2_pub_pkgs;
                                    if let Some(round2_secret_pkg) = &session.private.round2_secret
                                    {
                                        let (secret_pkg, pub_pkg) =
                                            match frost_secp256k1::keys::dkg::part3(
                                                round2_secret_pkg,
                                                &round1_pkgs,
                                                round2_pkgs,
                                            ) {
                                                Ok(v) => {
                                                    info!("part3 finished");
                                                    v
                                                }
                                                Err(err) => {
                                                    warn!(%err, "part1 aborted, dkg part1 failed");
                                                    return;
                                                }
                                            };
                                        match save_key_package(
                                            request.session_id,
                                            swarm.local_peer_id(),
                                            &secret_pkg,
                                        ) {
                                            Ok(path) => {
                                                info!("key package saved: {}", path.display());
                                            }
                                            Err(err) => {
                                                warn!(%err, "failed to save key package");
                                            }
                                        }
                                        session.public.public_key_package = Some(pub_pkg);
                                        let serialized_pub_session = match serde_json::to_string(
                                            &session.public,
                                        ) {
                                            Ok(v) => v,
                                            Err(err) => {
                                                warn!(%err, "failed to serialize public session");
                                                return;
                                            }
                                        };

                                        let out = GossipMessage {
                                            session_id: request.session_id,
                                            round_kind: RoundKind::Part3,
                                            threshold: session.public.threshold,
                                            payload: serialized_pub_session.into_bytes(),
                                        };
                                        let bytes =
                                            serde_json::to_vec(&out).expect("encode gossip msg");

                                        let frost_topic = gossipsub::IdentTopic::new(FROST_TOPIC);

                                        let publish_res = swarm
                                            .behaviour_mut()
                                            .gossipsub
                                            .publish(frost_topic, bytes);

                                        info!(
                                            "gossip part3 broadcast: session_id={}, ok={}",
                                            request.session_id,
                                            publish_res.is_ok()
                                        );
                                    } else {
                                        warn!("part3 skipped: missing round2 secret");
                                    }
                                }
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

fn save_key_package(
    session_id: uuid::Uuid,
    peer_id: &libp2p::PeerId,
    key: &frost_secp256k1::keys::KeyPackage,
) -> std::io::Result<PathBuf> {
    let dir = PathBuf::from("frost_secrets");
    fs::create_dir_all(&dir)?;
    let filename = format!("{session_id}-{peer_id}.keypkg");
    let path = dir.join(filename);
    let bytes = key.serialize().expect("serialize key package");
    fs::write(&path, &bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(path)
}
