//! Measures the cost of spawning short-lived children from a process that holds
//! a large heap, the shape of prefrontal-core when it runs git.
//!
//! Usage: `cargo run --release -p prefrontal-process --example spawn_heap_bench
//! -- [heap_mib] [spawns]` (defaults: 1024 MiB, 200 spawns of `git rev-parse HEAD`
//! in the current directory).
//!
//! It prints the loop's wall time and this process's own user+system CPU over
//! the loop (the children's CPU is not counted).

use std::{
    hint::black_box,
    time::{Duration, Instant},
};

fn spawn_loop(spawns: usize) -> Duration {
    let started = Instant::now();
    for _ in 0..spawns {
        let output = prefrontal_process::Command::new("git")
            .args(["rev-parse", "HEAD"])
            .output()
            .expect("spawn git");
        assert!(output.status.success(), "git rev-parse HEAD failed");
    }
    started.elapsed()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let heap_mib: usize = args.next().map_or(1024, |v| v.parse().unwrap());
    let spawns: usize = args.next().map_or(200, |v| v.parse().unwrap());

    // Many medium allocations, every page touched, so the heap is resident and
    // spread over malloc's zones the way a long-running daemon's heap is.
    const CHUNK: usize = 64 * 1024;
    let mut heap: Vec<Vec<u8>> = Vec::with_capacity(heap_mib * 1024 * 1024 / CHUNK);
    for index in 0..heap.capacity() {
        heap.push(vec![(index % 251) as u8 + 1; CHUNK]);
    }
    black_box(&heap);

    let cpu_before = prefrontal_process::self_cpu_time().unwrap();
    let wall = spawn_loop(spawns);
    let cpu = prefrontal_process::self_cpu_time().unwrap() - cpu_before;

    println!(
        "heap={heap_mib}MiB spawns={spawns} wall={:.3}s per_spawn={:.2}ms self_cpu={:.3}s",
        wall.as_secs_f64(),
        wall.as_secs_f64() * 1000.0 / spawns as f64,
        cpu.as_secs_f64(),
    );
}
