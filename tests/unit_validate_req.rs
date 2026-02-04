use frost::behaviour::{FrostReq, RoundKind, PROTOCOL_VERSION};
use frost::handlers::request_response::validate_req;
use uuid::Uuid;

fn base_req() -> FrostReq {
    FrostReq {
        message_id: "msg-1".to_string(),
        protocol_v: PROTOCOL_VERSION.to_string(),
        session_id: Uuid::new_v4(),
        msg_kind: RoundKind::KeygenCommit,
        payload: vec![1, 2, 3],
    }
}

#[test]
fn validate_req_rejects_wrong_protocol() {
    let mut req = base_req();
    req.protocol_v = "/wrong/0.0.1".to_string();
    let (ok, reason) = validate_req(&req);
    assert!(!ok);
    assert_eq!(reason, Some("wrong protocol".to_string()));
}

#[test]
fn validate_req_rejects_empty_payload() {
    let mut req = base_req();
    req.payload.clear();
    let (ok, reason) = validate_req(&req);
    assert!(!ok);
    assert_eq!(reason, Some("no payload".to_string()));
}

#[test]
fn validate_req_accepts_valid_request() {
    let req = base_req();
    let (ok, reason) = validate_req(&req);
    assert!(ok);
    assert!(reason.is_none());
}
