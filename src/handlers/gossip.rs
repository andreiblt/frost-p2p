use std::{collections::BTreeMap, fs, io};

use frost_secp256k1::{
    Identifier,
    keys::dkg,
    rand_core::{self, OsRng},
};
use libp2p::{
    PeerId, Swarm,
    gossipsub::{self, Event},
};
use serde::Serialize;
use serde_json::value::Serializer;
use tracing::{info, warn};
use uuid::Uuid;

use crate::state::{AppState, SessionState};
use crate::{
    behaviour::{
        FrostBehaviour, FrostReq, GossipMessage, MessageType, PROTOCOL_VERSION, RoundKind,
    },
    state::PublicSessionState,
};

fn get_peer_identifier(
    peer_id: &PeerId,
    session_id: Uuid,
) -> Result<Identifier, frost_secp256k1::Error> {
    Identifier::derive(
        [
            b"frost-id",
            session_id.to_string().as_bytes(),
            peer_id.to_bytes().as_ref(),
        ]
        .concat()
        .as_slice(),
    )
}

fn send_round2_packages(
    swarm: &mut Swarm<FrostBehaviour>,
    session_id: Uuid,
    session: &SessionState,
    outgoing: &BTreeMap<Identifier, dkg::round2::Package>,
) {
    let part2_pkgs = outgoing;
    info!(
        "gossip part2 send: recipients={}, participants={}",
        part2_pkgs.len(),
        session.public.participants_keygen.len()
    );

    for (recipient_id, pkg) in part2_pkgs {
        if let Some(peer_id) = session
            .public
            .participants_keygen
            .iter()
            .find_map(|(peer_id, id)| (id == recipient_id).then_some(*peer_id))
        {
            if let Ok(payload) = pkg.serialize() {
                let req = FrostReq {
                    message_id: format!("r2-{}", session_id),
                    protocol_v: PROTOCOL_VERSION.to_string(),
                    session_id,
                    msg_kind: MessageType::Round2,
                    payload,
                };

                let req_id = swarm.behaviour_mut().rr.send_request(&peer_id, req);
                info!(
                    "gossip part2 sent: session_id={}, to={}, req_id={:?}",
                    session_id, peer_id, req_id
                );
            } else {
                warn!("gossip part2 skipped: failed to serialize package");
            }
        }
    }
}

fn handle_init(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    topic: gossipsub::TopicHash,
    propagation_source: PeerId,
    peer_id: PeerId,
) {
    let (min, max) = msg.threshold;
    info!("gossip init: local_peer={peer_id}");
    let session = state
        .sessions
        .entry(msg.session_id)
        .or_insert_with(|| SessionState::new((min, max)));
    if session.public.initiator.is_some() {
        info!("init gossip ignore, round 1 initiator already exists");
        return;
    }

    session.public.initiator = Some(propagation_source);

    if session.private.round1_secret.is_some() {
        info!("init gossip ignore, round 1 secret already exists");
        return;
    }

    let current_peer_identifier = match get_peer_identifier(&peer_id, msg.session_id) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part 1 aborted, peer identifier derive failed");
            return;
        }
    };

    let (secret_pkg, pub_pkg) = match frost_secp256k1::keys::dkg::part1(
        current_peer_identifier,
        max,
        min,
        rand_core::OsRng,
    ) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part1 aborted, dkg part1 failed");
            return;
        }
    };
    session
        .public
        .participants_keygen
        .entry(peer_id)
        .or_insert(current_peer_identifier);
    println!("inserted {}", peer_id);
    session.private.round1_secret = Some(secret_pkg);

    let payload = pub_pkg.serialize().expect("serialize round 1 pkg");
    session
        .public
        .round1_pub_pkgs
        .insert(current_peer_identifier, pub_pkg);
    let out = GossipMessage {
        session_id: msg.session_id,
        round_kind: RoundKind::Part1,
        threshold: (min, max),
        payload,
    };
    let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
    let publish_res = swarm.behaviour_mut().gossipsub.publish(topic, bytes);

    info!(
        "gossip part1 broadcast: session_id={}, ok={}",
        msg.session_id,
        publish_res.is_ok()
    );
}

fn handle_part1(
    swarm: &mut Swarm<FrostBehaviour>,
    state: &mut AppState,
    msg: &GossipMessage,
    sender_peer: PeerId,
) {
    info!("gossip part1 received from {sender_peer}");
    let sender_identifier = match get_peer_identifier(&sender_peer, msg.session_id) {
        Ok(v) => v,
        Err(err) => {
            warn!(%err, "part 1 aborted, peer identifier derive failed");
            return;
        }
    };
    let incoming_package =
        match frost_secp256k1::keys::dkg::round1::Package::deserialize(&msg.payload) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part1 aborted, failed to deserialize incoming package");
                return;
            }
        };

    let session = match state.sessions.get_mut(&msg.session_id) {
        Some(v) => v,
        None => {
            warn!("ERR, no available session");
            return;
        }
    };

    session
        .public
        .participants_keygen
        .entry(sender_peer)
        .or_insert(sender_identifier);
    session
        .public
        .round1_pub_pkgs
        .entry(sender_identifier)
        .or_insert(incoming_package);
    info!(
        "gossip part1 stored: session_id={}, total_pkgs={}",
        msg.session_id,
        session.public.round1_pub_pkgs.len()
    );

    let (_, max) = msg.threshold;
    if session.public.round1_pub_pkgs.len() == max as usize
        && session.private.round2_secret.is_none()
    {
        let local_identifier = match get_peer_identifier(swarm.local_peer_id(), msg.session_id) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part2 skipped, local identifier derive failed");
                return;
            }
        };
        let round1_others: BTreeMap<Identifier, dkg::round1::Package> = session
            .public
            .round1_pub_pkgs
            .iter()
            .filter(|(id, _)| **id != local_identifier)
            .map(|(id, pkg)| (*id, pkg.clone()))
            .collect();
        let expected = max.saturating_sub(1) as usize;
        if round1_others.len() != expected {
            warn!(
                "gossip part2 skipped: expected {expected} round1 packages, got {}",
                round1_others.len()
            );
            return;
        }
        let round1_secret = match session.private.round1_secret.take() {
            Some(v) => v,
            None => {
                warn!("gossip part2 skipped: missing round1 secret");
                return;
            }
        };
        let (round2_secret, round2_pkgs) = match dkg::part2(round1_secret, &round1_others) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "part2 aborted, dkg part2 failed");
                return;
            }
        };
        session.private.round2_secret = Some(round2_secret);
        info!("gossip part2 trigger: session_id={}", msg.session_id);
        send_round2_packages(swarm, msg.session_id, session, &round2_pkgs);
    }
}

pub fn handle(swarm: &mut Swarm<FrostBehaviour>, state: &mut AppState, event: gossipsub::Event) {
    match event {
        Event::Message {
            propagation_source,
            message_id: _message_id,
            message,
        } => {
            info!(
                "gossip msg from {propagation_source} on {:?}, {} bytes",
                message.topic,
                message.data.len()
            );
            if let Ok(msg) = serde_json::from_slice::<GossipMessage>(&message.data) {
                info!(
                    "gossip decoded: session_id={}, round={:?}, threshold={:?}",
                    msg.session_id, msg.round_kind, msg.threshold
                );
                let peer_id = *swarm.local_peer_id();
                match msg.round_kind {
                    RoundKind::Init => handle_init(
                        swarm,
                        state,
                        &msg,
                        message.topic,
                        propagation_source,
                        peer_id,
                    ),
                    RoundKind::Part1 => {
                        let sender_peer = message.source.unwrap_or(propagation_source);
                        handle_part1(swarm, state, &msg, sender_peer);
                    }
                    RoundKind::Part3 => {
                        let local_peer = *swarm.local_peer_id();
                        let deserialized_msg = match serde_json::from_slice::<GossipMessage>(
                            &message.data,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip part3 aborted, failed to deserialize message");
                                return;
                            }
                        };
                        let deserialized_session = match serde_json::from_slice::<PublicSessionState>(
                            &deserialized_msg.payload,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip part3 aborted, failed to incoming deserialize session state");
                                return;
                            }
                        };
                        let curr_session = state
                            .sessions
                            .entry(deserialized_msg.session_id)
                            .or_insert_with(|| SessionState {
                                public: deserialized_session.clone(),
                                private: Default::default(),
                            });

                        let initiator = match curr_session.public.initiator {
                            Some(v) => v,
                            None => {
                                warn!("gossip part3 aborted, initiator not set");
                                return;
                            }
                        };

                        if local_peer != initiator {
                            warn!("gossip part3 ignored, not the initiator");
                            return;
                        }

                        let participant_identifier = match curr_session
                            .public
                            .participants_keygen
                            .get(&propagation_source)
                        {
                            Some(v) => v,
                            None => {
                                warn!(
                                    "gossip part3 aborted, participant not found in keygen participants"
                                );
                                return;
                            }
                        };

                        curr_session
                            .public
                            .participants_keysign
                            .insert(propagation_source, *participant_identifier);

                        if curr_session.public.participants_keysign.len()
                            != curr_session.public.participants_keygen.len()
                        {
                            return;
                        }

                        let out = GossipMessage {
                            session_id: deserialized_msg.session_id,
                            round_kind: RoundKind::SignInit,
                            threshold: deserialized_msg.threshold,
                            payload: vec![],
                        };
                        let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
                        let _ = swarm
                            .behaviour_mut()
                            .gossipsub
                            .publish(message.topic, bytes);
                    }
                    RoundKind::SignInit => {
                        info!("gossip sign init received");
                        let local_peer = *swarm.local_peer_id();
                        let deserialized_msg = match serde_json::from_slice::<GossipMessage>(
                            &message.data,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part1 aborted, failed to deserialize message");
                                return;
                            }
                        };
                        let curr_session =
                            match state.sessions.get_mut(&deserialized_msg.session_id) {
                                Some(v) => v,
                                None => {
                                    warn!("gossip sign part1 aborted, session not found");
                                    return;
                                }
                            };
                        let initiator = match curr_session.public.initiator {
                            Some(v) => v,
                            None => {
                                warn!("gossip sign part1 aborted, initiator not set");
                                return;
                            }
                        };
                        if local_peer == initiator {
                            warn!(
                                "gossip sign part1 ignored, the initiator doesn't participate in signing"
                            );
                            return;
                        }

                        if !curr_session
                            .public
                            .participants_keygen
                            .contains_key(&local_peer)
                        {
                            warn!(
                                "gossip sign part1 ignored, current peer not in signing participants"
                            );
                            return;
                        }
                        let signing_package = match load_key_package(
                            deserialized_msg.session_id,
                            &peer_id,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part1 aborted, failed to load key package");
                                return;
                            }
                        };
                        let (nonces, commitments) = frost_secp256k1::round1::commit(
                            signing_package.signing_share(),
                            &mut OsRng,
                        );
                        info!(
                            "gossip sign part1 committed: session_id={}",
                            deserialized_msg.session_id
                        );
                        let peer_identifier = match get_peer_identifier(
                            &peer_id,
                            deserialized_msg.session_id,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part1 aborted, peer identifier derive failed");
                                return;
                            }
                        };
                        curr_session
                            .private
                            .sign_nonces
                            .insert(peer_identifier, nonces);
                        curr_session
                            .public
                            .signing_commitments
                            .insert(peer_identifier, commitments);

                        if curr_session.public.signing_commitments.len()
                            == curr_session.public.participants_keygen.len()
                        {
                            let encoded_commitments = match encode_commitments(
                                &curr_session.public.signing_commitments,
                            ) {
                                Ok(v) => v,
                                Err(err) => {
                                    warn!(%err, "gossip sign part1 aborted, failed to encode commitments map");
                                    return;
                                }
                            };
                            let out = GossipMessage {
                                session_id: deserialized_msg.session_id,
                                round_kind: RoundKind::SignPart1,
                                threshold: deserialized_msg.threshold,
                                payload: encoded_commitments,
                            };

                            let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
                            let _ = swarm
                                .behaviour_mut()
                                .gossipsub
                                .publish(message.topic, bytes);
                        }
                    }
                    RoundKind::SignPart1 => {
                        let local_peer = *swarm.local_peer_id();
                        let deserialized_msg = match serde_json::from_slice::<GossipMessage>(
                            &message.data,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part1 aborted, failed to deserialize message");
                                return;
                            }
                        };
                        let curr_session =
                            match state.sessions.get_mut(&deserialized_msg.session_id) {
                                Some(v) => v,
                                None => {
                                    warn!("gossip sign part1 aborted, session not found");
                                    return;
                                }
                            };
                        let initiator = match curr_session.public.initiator {
                            Some(v) => v,
                            None => {
                                warn!("gossip sign part1 aborted, initiator not set");
                                return;
                            }
                        };
                        if local_peer != initiator {
                            warn!(
                                "gossip sign part2 ignored, only the initiator can collect commitments and build signing package"
                            );
                            return;
                        }
                        let commitments_map = match decode_commitments(&deserialized_msg.payload) {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part2 aborted, failed to deserialize commitments map");
                                return;
                            }
                        };

                        // TODO: add message to state
                        let signing_package =
                            frost_secp256k1::SigningPackage::new(commitments_map, b"message");

                        let payload = match signing_package.serialize() {
                            Ok(v) => v,
                            Err(err) => {
                                warn!(%err, "gossip sign part2 aborted, failed to serialize signing package");
                                return;
                            }
                        };

                        let out = GossipMessage {
                            session_id: deserialized_msg.session_id,
                            round_kind: RoundKind::SignPart2,
                            threshold: deserialized_msg.threshold,
                            payload,
                        };

                        let bytes = serde_json::to_vec(&out).expect("encode gossip msg");
                        let _ = swarm
                            .behaviour_mut()
                            .gossipsub
                            .publish(message.topic, bytes);
                    }
                    RoundKind::SignPart2 => {
                        // as participants receive signing package
                    }
                    _ => {}
                }
            } else {
                warn!("gossip decode failed: invalid message payload");
            }
        }
        Event::Subscribed { peer_id, topic } => {
            info!("gossip subscribed: {peer_id} on {topic}");
            if peer_id != *swarm.local_peer_id() {
                state.gossip_subscribers.insert(peer_id);
            }
        }
        Event::Unsubscribed { peer_id, topic } => {
            info!("gossip unsubscribed: {peer_id} on {topic}");
            state.gossip_subscribers.remove(&peer_id);
        }
        _ => {}
    }
}

fn load_key_package(
    session_id: Uuid,
    peer_id: &PeerId,
) -> io::Result<frost_secp256k1::keys::KeyPackage> {
    let path = format!("frost_secrets/{session_id}-{peer_id}.keypkg");
    let bytes = fs::read(path)?;
    let key = frost_secp256k1::keys::KeyPackage::deserialize(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(key)
}

fn encode_commitments(
    map: &BTreeMap<Identifier, frost_secp256k1::round1::SigningCommitments>,
) -> Result<Vec<u8>, serde_json::Error> {
    let list: Vec<(Vec<u8>, Vec<u8>)> = map
        .iter()
        .map(|(id, c)| (id.serialize(), c.serialize().unwrap()))
        .collect();
    serde_json::to_vec(&list)
}

fn decode_commitments(
    bytes: &[u8],
) -> Result<
    BTreeMap<Identifier, frost_secp256k1::round1::SigningCommitments>,
    Box<dyn std::error::Error>,
> {
    let list: Vec<(Vec<u8>, Vec<u8>)> = serde_json::from_slice(bytes)?;
    let mut map = BTreeMap::new();
    for (id_bytes, c_bytes) in list {
        let id = Identifier::deserialize(&id_bytes)?;
        let c = frost_secp256k1::round1::SigningCommitments::deserialize(&c_bytes)?;
        map.insert(id, c);
    }
    Ok(map)
}
