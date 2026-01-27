use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomReq {
    pub message_id: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomRes {
    pub message_id: String,
    pub ok: bool,
    pub reason: Option<String>,
}
