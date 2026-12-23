use super::*;
use subc_transport::{AuthError, AuthStage};

fn proof_eof() -> AuthError {
    AuthError::UnexpectedEof {
        stage: AuthStage::ServerProof,
        expected: 4,
        actual: 0,
    }
}

#[tokio::test]
async fn eof_before_server_proof_retries_once() {
    let mut attempts = 0;
    let result = retry_handshake(
        || {
            attempts += 1;
            std::future::ready(if attempts == 1 {
                Err(proof_eof())
            } else {
                Ok("authenticated")
            })
        },
        eof_before_server_proof,
    )
    .await;
    assert_eq!(result.unwrap(), "authenticated");
    assert_eq!(attempts, 2);
}

#[tokio::test]
async fn second_handshake_eof_is_returned_without_a_third_attempt() {
    let mut attempts = 0;
    let result: Result<(), _> = retry_handshake(
        || {
            attempts += 1;
            std::future::ready(Err(proof_eof()))
        },
        eof_before_server_proof,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(attempts, 2);
}

#[tokio::test]
async fn invalid_proof_or_later_eof_is_never_retried() {
    for error in [
        AuthError::InvalidServerProof,
        AuthError::Timeout {
            stage: AuthStage::ServerProof,
            deadline: Duration::from_secs(2),
        },
        AuthError::UnexpectedEof {
            stage: AuthStage::ClientAuth,
            expected: 4,
            actual: 0,
        },
    ] {
        let message = error.to_string();
        let mut error = Some(error);
        let mut attempts = 0;
        let result: Result<(), _> = retry_handshake(
            || {
                attempts += 1;
                std::future::ready(Err(error
                    .take()
                    .expect("must not retry this authentication failure")))
            },
            eof_before_server_proof,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(attempts, 1, "{message}");
    }
}

#[tokio::test(start_paused = true)]
async fn preflight_queue_timeout_names_core_and_never_acquires_a_slot() {
    let gate = PreflightGate::new(1, Duration::from_secs(1));
    let slot = gate.acquire().await.unwrap();
    let message = gate.acquire().await.unwrap_err();
    assert_eq!(message, "request not sent: core's preflight queue deadline elapsed before acquiring a slot (queued 1000 ms)");
    drop(slot);
    assert!(gate.acquire().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn cancelled_preflight_releases_its_slot() {
    let gate = Arc::new(PreflightGate::new(1, Duration::from_secs(1)));
    let task_gate = Arc::clone(&gate);
    let (entered, started) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _slot = task_gate.acquire().await.unwrap();
        entered.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    started.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(gate.acquire().await.is_ok());
}
