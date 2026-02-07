use std::collections::{BTreeMap, HashMap, HashSet};

use frost_secp256k1::{Identifier, keys::dkg};
use libp2p::PeerId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::registry::PeerRegistry;

// TODO: everything here is unbounded, big no no
#[derive(Default)]
pub struct AppState {
    pub registry: PeerRegistry,
    pub sessions: HashMap<Uuid, SessionState>,
    pub gossip_subscribers: HashSet<PeerId>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            registry: PeerRegistry::new(),
            sessions: HashMap::new(),
            gossip_subscribers: HashSet::new(),
        }
    }
}

#[derive(Clone)]
pub struct SessionState {
    pub public: PublicSessionState,
    pub private: PrivateSessionState,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PublicSessionState {
    pub initiator: Option<PeerId>,
    pub threshold: (u16, u16),
    pub participants_keygen: HashMap<PeerId, Identifier>,
    pub participants_keysign: HashMap<PeerId, Identifier>,
    pub signing_message: Option<Vec<u8>>,
    pub round1_pub_pkgs: BTreeMap<Identifier, dkg::round1::Package>,
    pub public_key_package: Option<frost_secp256k1::keys::PublicKeyPackage>,
    pub signing_commitments: BTreeMap<Identifier, frost_secp256k1::round1::SigningCommitments>,
    pub signing_shares: BTreeMap<Identifier, frost_secp256k1::round2::SignatureShare>,
}

#[derive(Clone, Default)]
pub struct PrivateSessionState {
    pub round1_secret: Option<dkg::round1::SecretPackage>,
    pub round2_secret: Option<dkg::round2::SecretPackage>,
    pub round2_pub_pkgs: BTreeMap<Identifier, dkg::round2::Package>,
    pub sign_nonces: HashMap<Identifier, frost_secp256k1::round1::SigningNonces>,
}

impl PrivateSessionState {
    pub fn new() -> Self {
        Self {
            round1_secret: None,
            round2_secret: None,
            round2_pub_pkgs: BTreeMap::new(),
            sign_nonces: HashMap::new(),
        }
    }
}

impl SessionState {
    pub fn new(threshold: (u16, u16)) -> Self {
        Self {
            public: PublicSessionState {
                initiator: None,
                threshold,
                participants_keygen: HashMap::new(),
                participants_keysign: HashMap::new(),
                signing_message: None,
                round1_pub_pkgs: BTreeMap::new(),
                public_key_package: None,
                signing_commitments: BTreeMap::new(),
                signing_shares: BTreeMap::new(),
            },
            private: PrivateSessionState {
                round1_secret: None,
                round2_secret: None,
                round2_pub_pkgs: BTreeMap::new(),
                sign_nonces: HashMap::new(),
            },
        }
    }
}
