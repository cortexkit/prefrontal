use super::*;

#[test]
fn send_promote_v2_recorded_send_and_status_replies_decode_without_a_pending_run_id() {
    for (host, sample) in crate::send_promote_v2_samples::samples() {
        for (key, method) in [
            ("session.send", OP_SESSION_SEND),
            (
                "session.send_status.pending",
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            ),
            (
                "session.send_status.landed",
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            ),
        ] {
            // The recording stores result bodies; the transport adds the role
            // envelope before prefrontal's shared wire reader decodes them.
            let bytes = cortexkit_role_llm_runner::wire::reply_body(&sample[key]).unwrap();
            let reply: LlmRunnerSendReply = parse_envelope(method, &bytes).unwrap();
            if key == "session.send_status.landed" {
                assert_eq!(
                    reply.delivered,
                    Some(LlmRunnerDeliveredAs::Step),
                    "{host} {key}"
                );
                assert_eq!(
                    reply.response,
                    LlmRunnerSendResponse::Finished {
                        run_id: sample[key]["run_id"].as_str().unwrap().into(),
                        reason: String::new(),
                    },
                    "{host} {key}"
                );
            } else {
                assert_eq!(reply.delivered, None, "{host} {key}");
                assert_eq!(
                    reply.response,
                    LlmRunnerSendResponse::Pending {
                        submission_id: Some(sample[key]["submission_id"].as_str().unwrap().into()),
                        send_awaits: None,
                    },
                    "{host} {key}"
                );
                assert_eq!(reply.response.run_id(), None, "{host} {key}");
                assert!(reply.response.queued(), "{host} {key}");
            }
        }
    }
}
