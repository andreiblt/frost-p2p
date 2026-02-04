use frost::behaviour::{FrostReq, RoundKind};
use frost::handlers::request_response::build_response;
use uuid::Uuid;

#[test]
fn build_response_preserves_message_id() {
    let req = FrostReq {
        message_id: "msg-123".to_string(),
        protocol_v: "/frost/0.0.1".to_string(),
        session_id: Uuid::new_v4(),
        msg_kind: RoundKind::KeygenInvite,
        payload: vec![1, 2, 3],
    };
    let res = build_response(&req);
    assert_eq!(res.message_id, req.message_id);
    assert!(res.ok);
    assert!(res.reason.is_none());
}
