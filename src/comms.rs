use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrostReq {
    pub message_id: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrostRes {
    pub message_id: String,
    pub ok: bool,
    pub reason: Option<String>,
}

enum EventType {
    Request(FrostReq),
    Response(FrostRes),
}

// Create Identity for each peer
// score, last message ts
