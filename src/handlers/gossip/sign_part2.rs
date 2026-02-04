use libp2p::Swarm;

use crate::behaviour::{FrostBehaviour, GossipMessage};
use crate::state::AppState;

pub fn handle(_swarm: &mut Swarm<FrostBehaviour>, _state: &mut AppState, _msg: &GossipMessage) {
    // as participants receive signing package
}
