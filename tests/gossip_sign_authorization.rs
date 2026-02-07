use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::sync::{Arc, Mutex};

use frost::behaviour::{
    FrostBehaviour, GossipMessage, KeygenFinalizePayload, KeygenInitPayload, RoundKind,
};
use frost::handlers::handle_gossip;
use frost::state::{AppState, SessionState};
use libp2p::gossipsub;
use libp2p::{PeerId, Swarm, SwarmBuilder, identity::Keypair, noise, tcp, yamux};
use tracing::Level;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

fn build_swarm() -> Swarm<FrostBehaviour> {
    let key = Keypair::generate_ed25519();
    let behaviour = FrostBehaviour::new(&key).expect("behaviour");
    SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .expect("transport")
        .with_behaviour(|_| behaviour)
        .expect("behaviour")
        .build()
}

fn gossip_event(
    source: PeerId,
    topic: &gossipsub::IdentTopic,
    msg: &GossipMessage,
    seq: u64,
) -> gossipsub::Event {
    let data = serde_json::to_vec(msg).expect("encode gossip msg");
    let message = gossipsub::Message {
        source: Some(source),
        data,
        sequence_number: Some(seq),
        topic: topic.hash(),
    };
    gossipsub::Event::Message {
        propagation_source: source,
        message_id: gossipsub::MessageId::from(seq.to_be_bytes().to_vec()),
        message,
    }
}

fn derive_identifier(peer_id: &PeerId, session_id: Uuid) -> frost_secp256k1::Identifier {
    frost_secp256k1::Identifier::derive(
        [
            b"frost-id",
            session_id.to_string().as_bytes(),
            peer_id.to_bytes().as_ref(),
        ]
        .concat()
        .as_slice(),
    )
    .expect("identifier")
}

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    fn contents(&self) -> String {
        let bytes = self.0.lock().expect("lock").clone();
        String::from_utf8(bytes).expect("utf8")
    }
}

struct SharedBufferWriter(Arc<Mutex<Vec<u8>>>);

impl io::Write for SharedBufferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for SharedBuffer {
    type Writer = SharedBufferWriter;

    fn make_writer(&'a self) -> Self::Writer {
        SharedBufferWriter(self.0.clone())
    }
}

#[tokio::test]
async fn sign_init_rejects_non_initiator_sender() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let local_peer = *swarm.local_peer_id();
    let initiator = PeerId::random();
    let attacker = PeerId::random();

    let mut session = SessionState::new((2, 3));
    session.public.initiator = Some(initiator);
    session
        .public
        .participants_keygen
        .insert(local_peer, derive_identifier(&local_peer, session_id));
    state.sessions.insert(session_id, session);

    let logs = SharedBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::WARN)
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::SignInit,
        threshold: (2, 3),
        payload: b"malicious".to_vec(),
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(attacker, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(session.public.signing_message.is_none());
    assert!(session.private.sign_nonces.is_empty());
    assert!(logs.contents().contains("SignInit sender is not initiator"));
}

#[tokio::test]
async fn sign_shares_rejects_mismatched_signing_package_message() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let local_peer = *swarm.local_peer_id();
    let initiator = PeerId::random();
    let other_peer = PeerId::random();
    let local_id = derive_identifier(&local_peer, session_id);
    let other_id = derive_identifier(&other_peer, session_id);

    let ids = vec![local_id, other_id];
    let (mut shares, _pubkey_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Custom(&ids),
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen");
    let secret_share = shares.remove(&local_id).expect("local share");
    let key_package = frost_secp256k1::keys::KeyPackage::try_from(secret_share).expect("key pkg");

    fs::create_dir_all("frost_secrets").expect("create frost_secrets");
    let key_path = format!("frost_secrets/{session_id}-{local_peer}.keypkg");
    let key_bytes = key_package.serialize().expect("serialize key pkg");
    fs::write(&key_path, key_bytes).expect("write key pkg");

    let (nonces, local_commitments) = frost_secp256k1::round1::commit(
        key_package.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let (_unused_nonces, other_commitments) = frost_secp256k1::round1::commit(
        key_package.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let mut commitments = BTreeMap::new();
    commitments.insert(local_id, local_commitments);
    commitments.insert(other_id, other_commitments);

    let signing_package = frost_secp256k1::SigningPackage::new(commitments, b"evil-message");
    let payload = signing_package
        .serialize()
        .expect("serialize signing package");

    let mut session = SessionState::new((2, 2));
    session.public.initiator = Some(initiator);
    session.public.signing_message = Some(b"approved-message".to_vec());
    session
        .public
        .participants_keygen
        .insert(local_peer, local_id);
    session.private.sign_nonces.insert(local_id, nonces);
    state.sessions.insert(session_id, session);

    let logs = SharedBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::WARN)
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::SignShares,
        threshold: (2, 2),
        payload,
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(initiator, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(session.private.sign_nonces.contains_key(&local_id));
    assert!(logs.contents().contains("signing package message mismatch"));

    let _ = fs::remove_file(&key_path);
}

#[tokio::test]
async fn sign_shares_consumes_nonces_once() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let local_peer = *swarm.local_peer_id();
    let initiator = PeerId::random();
    let other_peer = PeerId::random();
    let local_id = derive_identifier(&local_peer, session_id);
    let other_id = derive_identifier(&other_peer, session_id);

    let ids = vec![local_id, other_id];
    let (mut shares, _pubkey_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Custom(&ids),
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen");
    let secret_share = shares.remove(&local_id).expect("local share");
    let key_package = frost_secp256k1::keys::KeyPackage::try_from(secret_share).expect("key pkg");

    fs::create_dir_all("frost_secrets").expect("create frost_secrets");
    let key_path = format!("frost_secrets/{session_id}-{local_peer}.keypkg");
    let key_bytes = key_package.serialize().expect("serialize key pkg");
    fs::write(&key_path, key_bytes).expect("write key pkg");

    let (nonces, local_commitments) = frost_secp256k1::round1::commit(
        key_package.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let (_unused_nonces, other_commitments) = frost_secp256k1::round1::commit(
        key_package.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let mut commitments = BTreeMap::new();
    commitments.insert(local_id, local_commitments);
    commitments.insert(other_id, other_commitments);

    let signing_package = frost_secp256k1::SigningPackage::new(commitments, b"approved-message");
    let payload = signing_package
        .serialize()
        .expect("serialize signing package");

    let mut session = SessionState::new((2, 2));
    session.public.initiator = Some(initiator);
    session.public.signing_message = Some(b"approved-message".to_vec());
    session
        .public
        .participants_keygen
        .insert(local_peer, local_id);
    session.private.sign_nonces.insert(local_id, nonces);
    state.sessions.insert(session_id, session);

    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::SignShares,
        threshold: (2, 2),
        payload: payload.clone(),
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(initiator, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(
        !session.private.sign_nonces.contains_key(&local_id),
        "nonce must be consumed after first successful signing share generation"
    );

    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(initiator, &topic, &msg, 2),
    );
    let session = state.sessions.get(&session_id).expect("session");
    assert!(
        !session.private.sign_nonces.contains_key(&local_id),
        "replayed SignShares must not resurrect or reuse consumed nonce"
    );

    let _ = fs::remove_file(&key_path);
}

#[tokio::test]
async fn keygen_finalize_rejects_unknown_sender_participant_injection() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let initiator = PeerId::random();
    let legit_peer = PeerId::random();
    let attacker = PeerId::random();

    let mut session = SessionState::new((2, 3));
    session.public.initiator = Some(initiator);
    session
        .public
        .participants_keygen
        .insert(legit_peer, derive_identifier(&legit_peer, session_id));
    state.sessions.insert(session_id, session);

    let mut participants_keygen = HashMap::new();
    participants_keygen.insert(legit_peer, derive_identifier(&legit_peer, session_id));
    participants_keygen.insert(attacker, derive_identifier(&attacker, session_id));
    let (_shares, public_key_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Default,
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen");

    let finalize_payload = KeygenFinalizePayload {
        initiator,
        participants_keygen,
        public_key_package,
    };
    let payload = serde_json::to_vec(&finalize_payload).expect("serialize finalize payload");
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenFinalize,
        threshold: (2, 3),
        payload,
    };

    let logs = SharedBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::WARN)
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(attacker, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(
        !session.public.participants_keygen.contains_key(&attacker),
        "unknown finalize sender must not be able to inject participants"
    );
    assert!(
        logs.contents()
            .contains("gossip part3 aborted, finalize sender not in keygen participants")
    );
}

#[tokio::test]
async fn keygen_finalize_does_not_bootstrap_unknown_session() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let initiator = PeerId::random();
    let sender = PeerId::random();

    let mut participants_keygen = HashMap::new();
    participants_keygen.insert(sender, derive_identifier(&sender, session_id));
    let (_shares, public_key_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Default,
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen");
    let finalize_payload = KeygenFinalizePayload {
        initiator,
        participants_keygen,
        public_key_package,
    };
    let payload = serde_json::to_vec(&finalize_payload).expect("serialize finalize payload");
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenFinalize,
        threshold: (2, 2),
        payload,
    };

    let logs = SharedBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::WARN)
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(sender, &topic, &msg, 1),
    );

    assert!(
        !state.sessions.contains_key(&session_id),
        "finalize from unknown session must not create session state"
    );
    assert!(
        logs.contents()
            .contains("gossip part3 aborted, session not found")
    );
}

#[tokio::test]
async fn keygen_finalize_rejects_public_key_package_mismatch() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let initiator = *swarm.local_peer_id();
    let sender = PeerId::random();

    let (_shares_one, existing_public_key_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Default,
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen one");
    let (_shares_two, mismatched_public_key_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Default,
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen two");

    let mut session = SessionState::new((2, 2));
    session.public.initiator = Some(initiator);
    session
        .public
        .participants_keygen
        .insert(sender, derive_identifier(&sender, session_id));
    session.public.public_key_package = Some(existing_public_key_package.clone());
    state.sessions.insert(session_id, session);

    let mut participants_keygen = HashMap::new();
    participants_keygen.insert(sender, derive_identifier(&sender, session_id));
    let finalize_payload = KeygenFinalizePayload {
        initiator,
        participants_keygen,
        public_key_package: mismatched_public_key_package,
    };
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenFinalize,
        threshold: (2, 2),
        payload: serde_json::to_vec(&finalize_payload).expect("serialize finalize payload"),
    };

    let logs = SharedBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::WARN)
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(sender, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert_eq!(
        session.public.public_key_package,
        Some(existing_public_key_package)
    );
    assert!(
        logs.contents()
            .contains("gossip part3 aborted, finalize public key package mismatch")
    );
}

#[tokio::test]
async fn keygen_commit_rejects_sender_outside_allowlist() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let local_peer = *swarm.local_peer_id();
    let legit_peer = PeerId::random();
    let attacker = PeerId::random();

    let init_payload = KeygenInitPayload {
        initiator: local_peer,
        participants: vec![local_peer, legit_peer],
    };
    let init = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenInit,
        threshold: (2, 2),
        payload: serde_json::to_vec(&init_payload).expect("serialize init payload"),
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(local_peer, &topic, &init, 1),
    );

    let attacker_id = derive_identifier(&attacker, session_id);
    let (_secret, attacker_pkg) =
        frost_secp256k1::keys::dkg::part1(attacker_id, 2, 2, frost_secp256k1::rand_core::OsRng)
            .expect("attacker part1");
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenCommit,
        threshold: (2, 2),
        payload: attacker_pkg
            .serialize()
            .expect("serialize attacker package"),
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(attacker, &topic, &msg, 2),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert_eq!(session.public.participants_keygen.len(), 2);
    assert!(!session.public.participants_keygen.contains_key(&attacker));
    assert_eq!(
        session.public.round1_pub_pkgs.len(),
        1,
        "unknown allowlist sender must not be able to add keygen package"
    );
}

#[tokio::test]
async fn sign_aggregate_rejects_non_selected_participant_share() {
    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/dkg-sign");
    let initiator = *swarm.local_peer_id();
    let selected_one = PeerId::random();
    let selected_two = PeerId::random();
    let outsider = PeerId::random();
    let selected_one_id = derive_identifier(&selected_one, session_id);
    let selected_two_id = derive_identifier(&selected_two, session_id);
    let outsider_id = derive_identifier(&outsider, session_id);

    let ids = vec![selected_one_id, selected_two_id];
    let (mut shares, public_key_package) = frost_secp256k1::keys::generate_with_dealer(
        2,
        2,
        frost_secp256k1::keys::IdentifierList::Custom(&ids),
        frost_secp256k1::rand_core::OsRng,
    )
    .expect("dealer keygen");
    let key_package_one = frost_secp256k1::keys::KeyPackage::try_from(
        shares.remove(&selected_one_id).expect("share one"),
    )
    .expect("key package one");
    let key_package_two = frost_secp256k1::keys::KeyPackage::try_from(
        shares.remove(&selected_two_id).expect("share two"),
    )
    .expect("key package two");

    let (nonces_one, commitments_one) = frost_secp256k1::round1::commit(
        key_package_one.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let (_nonces_two, commitments_two) = frost_secp256k1::round1::commit(
        key_package_two.signing_share(),
        &mut frost_secp256k1::rand_core::OsRng,
    );
    let mut commitments = BTreeMap::new();
    commitments.insert(selected_one_id, commitments_one);
    commitments.insert(selected_two_id, commitments_two);
    let signing_package = frost_secp256k1::SigningPackage::new(commitments.clone(), b"approved");
    let share_one = frost_secp256k1::round2::sign(&signing_package, &nonces_one, &key_package_one)
        .expect("share");

    let mut session = SessionState::new((2, 3));
    session.public.initiator = Some(initiator);
    session.public.signing_message = Some(b"approved".to_vec());
    session.public.signing_commitments = commitments;
    session.public.public_key_package = Some(public_key_package);
    session
        .public
        .participants_keygen
        .insert(selected_one, selected_one_id);
    session
        .public
        .participants_keygen
        .insert(selected_two, selected_two_id);
    session
        .public
        .participants_keygen
        .insert(outsider, outsider_id);
    state.sessions.insert(session_id, session);

    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::SignAggregate,
        threshold: (2, 3),
        payload: frost_secp256k1::round2::SignatureShare::serialize(&share_one),
    };
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(outsider, &topic, &msg, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(
        session.public.signing_shares.is_empty(),
        "non-selected participant share must be ignored"
    );
}
