use libp2p::{PeerId, Swarm, gossipsub};
use tracing::{info, warn};

use crate::behaviour::{
    FrostBehaviour, FrostReq, FrostRes, GossipMessage, KeygenFinalizePayload, RoundKind,
};
use crate::state::AppState;

use super::utils::save_key_package;

const FROST_TOPIC: &str = "frost/dkg-sign";

pub fn handle_request(
    swarm: &mut Swarm<FrostBehaviour>,
    app_state: &mut AppState,
    peer: PeerId,
    request: FrostReq,
) -> FrostRes {
    let mut ok = true;
    let mut reason = None;

    if request.msg_kind == RoundKind::KeygenShare {
        info!("got req with type: Round2");
        let pkg = frost_secp256k1::keys::dkg::round2::Package::deserialize(&request.payload);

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
                    let session = match app_state.sessions.get_mut(&request.session_id) {
                        Some(v) => v,
                        None => {
                            warn!("ERR, no available session");
                            return FrostRes {
                                message_id: request.message_id.clone(),
                                ok: false,
                                reason: Some("no session".to_string()),
                            };
                        }
                    };
                    let expected_sender_id = match session.public.participants_keygen.get(&peer) {
                        Some(v) => *v,
                        None => {
                            warn!("part3 skipped: sender is not a keygen participant");
                            return FrostRes {
                                message_id: request.message_id.clone(),
                                ok: false,
                                reason: Some("sender is not a keygen participant".to_string()),
                            };
                        }
                    };
                    if expected_sender_id != sender_id {
                        warn!("part3 skipped: sender identifier mismatch");
                        return FrostRes {
                            message_id: request.message_id.clone(),
                            ok: false,
                            reason: Some("sender identifier mismatch".to_string()),
                        };
                    }

                    session.private.round2_pub_pkgs.insert(sender_id, pkg);
                    let (_, max) = session.public.threshold;
                    let expected = max.saturating_sub(1) as usize;

                    if session.private.round2_pub_pkgs.len() == expected {
                        info!("gossip part3 trigger: session_id={}", request.session_id);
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
                                return FrostRes {
                                    message_id: request.message_id.clone(),
                                    ok: false,
                                    reason: Some("local identifier derive failed".to_string()),
                                };
                            }
                        };
                        let round2_pkgs = &session.private.round2_pub_pkgs;
                        if let Some(round2_secret_pkg) = &session.private.round2_secret {
                            let (secret_pkg, pub_pkg) = match frost_secp256k1::keys::dkg::part3(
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
                                    return FrostRes {
                                        message_id: request.message_id.clone(),
                                        ok: false,
                                        reason: Some("dkg part1 failed".to_string()),
                                    };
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
                            session.public.public_key_package = Some(pub_pkg.clone());
                            let initiator = match session.public.initiator {
                                Some(v) => v,
                                None => {
                                    warn!("part3 skipped: initiator not set");
                                    return FrostRes {
                                        message_id: request.message_id.clone(),
                                        ok: false,
                                        reason: Some("initiator not set".to_string()),
                                    };
                                }
                            };
                            let finalize_payload = KeygenFinalizePayload {
                                initiator,
                                participants_keygen: session.public.participants_keygen.clone(),
                                public_key_package: pub_pkg,
                            };
                            let payload = match serde_json::to_vec(&finalize_payload) {
                                Ok(v) => v,
                                Err(err) => {
                                    warn!(%err, "failed to serialize keygen finalize payload");
                                    return FrostRes {
                                        message_id: request.message_id.clone(),
                                        ok: false,
                                        reason: Some(
                                            "serialize keygen finalize payload failed".to_string(),
                                        ),
                                    };
                                }
                            };
                            let out = GossipMessage {
                                session_id: request.session_id,
                                round_kind: RoundKind::KeygenFinalize,
                                threshold: session.public.threshold,
                                payload,
                            };
                            let bytes = serde_json::to_vec(&out).expect("encode gossip msg");

                            let frost_topic = gossipsub::IdentTopic::new(FROST_TOPIC);

                            let publish_res =
                                swarm.behaviour_mut().gossipsub.publish(frost_topic, bytes);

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

    FrostRes {
        message_id: request.message_id.clone(),
        ok,
        reason,
    }
}
