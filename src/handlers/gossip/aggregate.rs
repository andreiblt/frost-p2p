use libp2p::{PeerId, Swarm};
use tracing::{info, warn};

use crate::{
    behaviour::{FrostBehaviour, GossipMessage},
    state::AppState,
};

pub fn handle(
    state: &mut AppState,
    msg: &GossipMessage,
    propagating_source: PeerId,
    local_peer: PeerId,
) {
    let curr_session = match state.sessions.get_mut(&msg.session_id) {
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
        return;
    }

    let signing_share = match frost_secp256k1::round2::SignatureShare::deserialize(&msg.payload) {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(%err, "gossip sign aggregate aborted, failed to deserialize signing share");
            return;
        }
    };

    let propagating_source_identifier = match curr_session
        .public
        .participants_keygen
        .get(&propagating_source)
    {
        Some(v) => *v,
        None => {
            warn!(
                "gossip sign aggregate aborted, propagating source not found in keygen participants"
            );
            return;
        }
    };

    curr_session
        .public
        .signing_shares
        .entry(propagating_source_identifier)
        .or_insert(signing_share);

    if curr_session.public.signing_shares.len() != curr_session.public.participants_keysign.len() {
        return;
    }

    let pubkey_package = match curr_session.public.public_key_package.clone() {
        Some(v) => v,
        None => {
            warn!("gossip sign aggregate aborted, public key package not set");
            return;
        }
    };

    let signing_message = match &curr_session.public.signing_message {
        Some(v) => v,
        None => {
            warn!("gossip sign aggregate aborted, signing message not set");
            return;
        }
    };
    let signing_package = frost_secp256k1::SigningPackage::new(
        curr_session.public.signing_commitments.clone(),
        signing_message,
    );

    let group_signature = match frost_secp256k1::aggregate(
        &signing_package,
        &curr_session.public.signing_shares,
        &pubkey_package,
    ) {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(%err, "gossip sign aggregate aborted, failed to aggregate signature shares");
            return;
        }
    };

    let is_signature_valid = pubkey_package
        .verifying_key()
        .verify(signing_message, &group_signature)
        .is_ok();

    info!("is_signature_valid={}", is_signature_valid);
}
