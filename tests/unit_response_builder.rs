use frost::behaviour::FrostReq;
use frost::handlers::request_response::build_response;

#[test]
fn build_response_preserves_message_id() {
    let req = FrostReq {
        message_id: "msg-123".to_string(),
        payload: vec![1, 2, 3],
    };
    let res = build_response(&req);
    assert_eq!(res.message_id, req.message_id);
    assert!(res.ok);
    assert!(res.reason.is_none());
}
