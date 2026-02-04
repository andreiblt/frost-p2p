use std::collections::BTreeMap;
use std::fs;
use std::io;

use frost_secp256k1::Identifier;
use libp2p::PeerId;
use uuid::Uuid;

pub fn get_peer_identifier(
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

pub fn load_key_package(
    session_id: Uuid,
    peer_id: &PeerId,
) -> io::Result<frost_secp256k1::keys::KeyPackage> {
    let path = format!("frost_secrets/{session_id}-{peer_id}.keypkg");
    let bytes = fs::read(path)?;
    let key = frost_secp256k1::keys::KeyPackage::deserialize(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(key)
}

pub fn encode_commitments(
    map: &BTreeMap<Identifier, frost_secp256k1::round1::SigningCommitments>,
) -> Result<Vec<u8>, serde_json::Error> {
    let list: Vec<(Vec<u8>, Vec<u8>)> = map
        .iter()
        .map(|(id, c)| (id.serialize(), c.serialize().unwrap()))
        .collect();
    serde_json::to_vec(&list)
}

pub fn decode_commitments(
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
