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

#[cfg(test)]
mod tests {
    use super::{get_peer_identifier, load_key_package};
    use std::fs;
    use std::io::ErrorKind;

    use libp2p::PeerId;
    use uuid::Uuid;

    #[test]
    fn peer_identifier_is_deterministic() {
        let peer = PeerId::random();
        let session_id = Uuid::new_v4();
        let first = get_peer_identifier(&peer, session_id).expect("identifier");
        let second = get_peer_identifier(&peer, session_id).expect("identifier");
        assert_eq!(first, second);
    }

    #[test]
    fn peer_identifier_changes_with_peer() {
        let peer_one = PeerId::random();
        let peer_two = PeerId::random();
        let session_id = Uuid::new_v4();
        let first = get_peer_identifier(&peer_one, session_id).expect("identifier");
        let second = get_peer_identifier(&peer_two, session_id).expect("identifier");
        assert_ne!(first, second);
    }

    #[test]
    fn load_key_package_missing_returns_not_found() {
        let peer = PeerId::random();
        let session_id = Uuid::new_v4();
        let err = load_key_package(session_id, &peer).expect_err("missing file");
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn load_key_package_invalid_data_returns_invalid_data() {
        let peer = PeerId::random();
        let session_id = Uuid::new_v4();
        let path = format!("frost_secrets/{session_id}-{peer}.keypkg");
        fs::create_dir_all("frost_secrets").expect("ensure frost_secrets dir");
        fs::write(&path, b"invalid-keypkg-bytes").expect("write invalid keypkg");

        let err = load_key_package(session_id, &peer).expect_err("invalid data");
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        let _ = fs::remove_file(path);
    }
}
