use frost::behaviour::{FrostReq, FrostRes, RoundKind};
use uuid::Uuid;

#[test]
fn serde_roundtrip_request() {
    let req = FrostReq {
        message_id: "req-1".to_string(),
        protocol_v: "/frost/0.0.1".to_string(),
        session_id: Uuid::new_v4(),
        msg_kind: RoundKind::KeygenCommit,
        payload: vec![1, 2, 3, 4],
    };
    let data = serde_json::to_vec(&req).expect("serialize request");
    let decoded: FrostReq = serde_json::from_slice(&data).expect("deserialize request");
    assert_eq!(decoded.message_id, req.message_id);
    assert_eq!(decoded.protocol_v, req.protocol_v);
    assert_eq!(decoded.session_id, req.session_id);
    assert!(matches!(decoded.msg_kind, RoundKind::KeygenCommit));
    assert_eq!(decoded.payload, req.payload);
}

#[test]
fn serde_roundtrip_response() {
    let res = FrostRes {
        message_id: "res-1".to_string(),
        ok: true,
        reason: None,
    };
    let data = serde_json::to_vec(&res).expect("serialize response");
    let decoded: FrostRes = serde_json::from_slice(&data).expect("deserialize response");
    assert_eq!(decoded.message_id, res.message_id);
    assert_eq!(decoded.ok, res.ok);
    assert_eq!(decoded.reason, res.reason);
}
