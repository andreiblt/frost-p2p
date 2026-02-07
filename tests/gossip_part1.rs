use frost::behaviour::{FrostBehaviour, GossipMessage, KeygenInitPayload, RoundKind};
use frost::handlers::handle_gossip;
use frost::state::AppState;
use libp2p::gossipsub;
use libp2p::{Swarm, SwarmBuilder, identity::Keypair, noise, tcp, yamux};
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
    source: libp2p::PeerId,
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

fn derive_identifier(peer_id: &libp2p::PeerId, session_id: Uuid) -> frost_secp256k1::Identifier {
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

fn build_keygen_init(
    session_id: Uuid,
    threshold: (u16, u16),
    initiator: libp2p::PeerId,
    participants: Vec<libp2p::PeerId>,
) -> GossipMessage {
    let payload = serde_json::to_vec(&KeygenInitPayload {
        initiator,
        participants,
    })
    .expect("encode init payload");
    GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenInit,
        threshold,
        payload,
    }
}

#[tokio::test]
async fn part1_happy_path() {
    if std::env::var("RUN_NETWORK_TESTS").is_err() {
        eprintln!("Skipping network test; set RUN_NETWORK_TESTS=1 to enable");
        return;
    }

    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/key-exchange");
    let local_peer = *swarm.local_peer_id();
    let mut remote_peers = Vec::new();
    let mut participants = vec![local_peer];
    for _ in 0..4 {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        remote_peers.push(peer);
        participants.push(peer);
    }

    let init = build_keygen_init(session_id, (3, 5), local_peer, participants);
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(local_peer, &topic, &init, 1),
    );

    for (i, peer) in remote_peers.iter().enumerate() {
        let identifier = derive_identifier(peer, session_id);
        let (_secret, pkg) =
            frost_secp256k1::keys::dkg::part1(identifier, 5, 3, frost_secp256k1::rand_core::OsRng)
                .expect("part1");
        let payload = pkg.serialize().expect("serialize");
        let msg = GossipMessage {
            session_id,
            round_kind: RoundKind::KeygenCommit,
            threshold: (3, 5),
            payload,
        };
        handle_gossip(
            &mut swarm,
            &mut state,
            gossip_event(*peer, &topic, &msg, 2 + i as u64),
        );
    }

    let session = state.sessions.get(&session_id).expect("session");
    assert_eq!(session.public.threshold, (3, 5));
    assert!(session.private.round1_secret.is_some());
    assert_eq!(session.public.round1_pub_pkgs.len(), 5);
    assert_eq!(session.public.participants_keygen.len(), 5);
}

#[tokio::test]
async fn part1_no_other_peers() {
    if std::env::var("RUN_NETWORK_TESTS").is_err() {
        eprintln!("Skipping network test; set RUN_NETWORK_TESTS=1 to enable");
        return;
    }

    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/key-exchange");
    let local_peer = *swarm.local_peer_id();
    let mut participants = vec![local_peer];
    for _ in 0..4 {
        participants.push(Keypair::generate_ed25519().public().to_peer_id());
    }

    let init = build_keygen_init(session_id, (3, 5), local_peer, participants);
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(local_peer, &topic, &init, 1),
    );

    let session = state.sessions.get(&session_id).expect("session");
    assert!(session.private.round1_secret.is_some());
    assert_eq!(session.public.round1_pub_pkgs.len(), 1);
    assert_eq!(session.public.participants_keygen.len(), 5);
}

#[tokio::test]
async fn part1_not_enough_peers() {
    if std::env::var("RUN_NETWORK_TESTS").is_err() {
        eprintln!("Skipping network test; set RUN_NETWORK_TESTS=1 to enable");
        return;
    }

    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/key-exchange");
    let local_peer = *swarm.local_peer_id();
    let mut participants = vec![local_peer];
    for _ in 0..4 {
        participants.push(Keypair::generate_ed25519().public().to_peer_id());
    }

    let init = build_keygen_init(session_id, (3, 5), local_peer, participants);
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(local_peer, &topic, &init, 1),
    );

    let peer = Keypair::generate_ed25519().public().to_peer_id();
    let identifier = derive_identifier(&peer, session_id);
    let (_secret, pkg) =
        frost_secp256k1::keys::dkg::part1(identifier, 5, 3, frost_secp256k1::rand_core::OsRng)
            .expect("part1");
    let payload = pkg.serialize().expect("serialize");
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenCommit,
        threshold: (3, 5),
        payload,
    };
    handle_gossip(&mut swarm, &mut state, gossip_event(peer, &topic, &msg, 2));

    let session = state.sessions.get(&session_id).expect("session");
    assert!(session.public.round1_pub_pkgs.len() < 3);
}

#[tokio::test]
async fn part1_corrupted_payload() {
    if std::env::var("RUN_NETWORK_TESTS").is_err() {
        eprintln!("Skipping network test; set RUN_NETWORK_TESTS=1 to enable");
        return;
    }

    let mut swarm = build_swarm();
    let mut state = AppState::new();
    let session_id = Uuid::new_v4();
    let topic = gossipsub::IdentTopic::new("frost/key-exchange");
    let local_peer = *swarm.local_peer_id();
    let mut participants = vec![local_peer];
    for _ in 0..4 {
        participants.push(Keypair::generate_ed25519().public().to_peer_id());
    }

    let init = build_keygen_init(session_id, (3, 5), local_peer, participants);
    handle_gossip(
        &mut swarm,
        &mut state,
        gossip_event(local_peer, &topic, &init, 1),
    );

    let peer = Keypair::generate_ed25519().public().to_peer_id();
    let msg = GossipMessage {
        session_id,
        round_kind: RoundKind::KeygenCommit,
        threshold: (3, 5),
        payload: vec![1, 2, 3, 4, 5],
    };
    handle_gossip(&mut swarm, &mut state, gossip_event(peer, &topic, &msg, 2));

    let session = state.sessions.get(&session_id).expect("session");
    assert_eq!(session.public.round1_pub_pkgs.len(), 1);
}
