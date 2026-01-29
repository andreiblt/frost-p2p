use std::collections::HashMap;
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};

#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub addrs: Vec<Multiaddr>,
    pub last_seen: Option<Instant>,
    pub last_ping: Option<Instant>,
    pub last_rtt: Option<Duration>,
    pub last_failure: Option<Instant>,
}

#[derive(Debug, Default)]
pub struct PeerRegistry {
    peers: HashMap<PeerId, PeerInfo>,
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_addr(&mut self, peer_id: PeerId, addr: Multiaddr) {
        let entry = self.peers.entry(peer_id).or_insert_with(|| PeerInfo {
            addrs: Vec::new(),
            last_seen: None,
            last_ping: None,
            last_rtt: None,
            last_failure: None,
        });

        if !entry.addrs.contains(&addr) {
            entry.addrs.push(addr);
        }
        entry.last_seen = Some(Instant::now());
    }

    pub fn remove_addr(&mut self, peer_id: &PeerId, addr: &Multiaddr) {
        if let Some(info) = self.peers.get_mut(peer_id) {
            info.addrs.retain(|a| a != addr);
        }
    }

    pub fn mark_seen(&mut self, peer_id: PeerId) {
        let entry = self.peers.entry(peer_id).or_insert_with(|| PeerInfo {
            addrs: Vec::new(),
            last_seen: None,
            last_ping: None,
            last_rtt: None,
            last_failure: None,
        });
        entry.last_seen = Some(Instant::now());
    }

    pub fn mark_ping(&mut self, peer_id: PeerId, rtt: Option<Duration>) {
        let entry = self.peers.entry(peer_id).or_insert_with(|| PeerInfo {
            addrs: Vec::new(),
            last_seen: None,
            last_ping: None,
            last_rtt: None,
            last_failure: None,
        });
        entry.last_ping = Some(Instant::now());
        entry.last_rtt = rtt;
        if rtt.is_none() {
            entry.last_failure = Some(Instant::now());
        }
    }

    pub fn choose_coordinator(&mut self) {}

    pub fn get(&self, peer_id: &PeerId) -> Option<&PeerInfo> {
        self.peers.get(peer_id)
    }

    pub fn peers(&self) -> impl Iterator<Item = &PeerInfo> {
        self.peers.values()
    }
}
