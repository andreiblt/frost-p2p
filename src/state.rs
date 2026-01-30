use frost_secp256k1::{Identifier, keys::dkg};
use libp2p::PeerId;
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

// TODO: everything here is unbounded, big no no
struct SessionState {
    pub threshold: (u16, u16),
    pub participants: HashMap<PeerId, Identifier>,
    pub round1_secret: Option<dkg::round1::SecretPackage>,
    pub round1_pkgs: BTreeMap<Identifier, dkg::round1::Package>,
    pub round2_secret: Option<dkg::round2::SecretPackage>,
    pub round2_pkgs: BTreeMap<Identifier, dkg::round2::Package>,
}

struct SessionStore {
    pub sessions: HashMap<Uuid, SessionState>,
}
