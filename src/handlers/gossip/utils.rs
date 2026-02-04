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
