use super::*;

#[tokio::test]
async fn saturation_counts_capacity_and_releases_bytes_on_receive() {
    let (sender, mut events) = frame_queue();
    let mut bytes = Vec::with_capacity(BROCA_STREAM_BACKLOG_BYTES as usize / 2);
    bytes.push(1);
    buffer_frame(&sender, &events.budget, bytes).unwrap();
    assert!(
        buffer_frame(
            &sender,
            &events.budget,
            vec![2; BROCA_STREAM_BACKLOG_BYTES as usize / 2],
        )
        .is_err(),
        "capacity, not length, must consume the byte budget"
    );
    assert_eq!(events.recv().await.unwrap(), vec![1]);
    assert_eq!(
        events.budget.available_permits(),
        BROCA_STREAM_BACKLOG_BYTES as usize
    );
    buffer_frame(
        &sender,
        &events.budget,
        vec![3; BROCA_STREAM_BACKLOG_BYTES as usize / 2],
    )
    .unwrap();
}

#[tokio::test]
async fn oversized_control_is_admitted_alone_and_keeps_its_allocation() {
    let (sender, mut events) = frame_queue();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "kind": "control", "cursor": {"wal_seq": 1, "sub_index": 0},
        "unit": {"type": "message", "text": "x".repeat(BROCA_STREAM_BACKLOG_BYTES as usize + 1)}
    }))
    .unwrap();
    let length = bytes.len();
    let pointer = bytes.as_ptr();
    buffer_frame(&sender, &events.budget, bytes).unwrap();
    assert_eq!(events.budget.available_permits(), 0);
    assert!(buffer_frame(&sender, &events.budget, Vec::new()).is_err());
    let received = events.recv().await.unwrap();
    assert_eq!(received.as_ptr(), pointer);
    assert_eq!(received.len(), length);
    assert_eq!(
        events.budget.available_permits(),
        BROCA_STREAM_BACKLOG_BYTES as usize
    );
    buffer_frame(&sender, &events.budget, vec![9]).unwrap();
}

#[tokio::test]
async fn no_overflow_moves_payloads_without_copies() {
    const ITERATIONS: usize = 16_384;
    const BYTES: usize = 4_096;
    let (sender, mut events) = frame_queue();
    let mut bytes = vec![42; BYTES];
    let pointer = bytes.as_ptr();
    let started = std::time::Instant::now();
    for _ in 0..ITERATIONS {
        buffer_frame(&sender, &events.budget, bytes).unwrap();
        bytes = events.recv().await.unwrap();
        assert_eq!(
            bytes.as_ptr(),
            pointer,
            "enqueue and receive must move the same allocation"
        );
        std::hint::black_box(&bytes);
    }
    let bounded = started.elapsed();
    let (plain_tx, mut plain_rx) = mpsc::unbounded_channel();
    let started = std::time::Instant::now();
    for _ in 0..ITERATIONS {
        plain_tx.send(bytes).unwrap();
        bytes = plain_rx.recv().await.unwrap();
        std::hint::black_box(&bytes);
    }
    eprintln!("no-overflow: {ITERATIONS} frames, {} payload bytes, 0 payload copies (allocation identity); bounded={bounded:?}, plain={:?}", ITERATIONS * BYTES, started.elapsed());
}
