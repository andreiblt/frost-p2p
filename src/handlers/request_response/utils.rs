use std::fs;
use std::path::PathBuf;

pub fn save_key_package(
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
