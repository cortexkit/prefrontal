//! Measure fresh-schema and pre-migrated startup without a daemon or sibling checkout.
//! Run with `cargo run -p prefrontal-core-store --example startup_probe --features fault-seams -- 20 8`.

use prefrontal_core_store::{copy_migrated_template_for_tests, dev_descriptor, AlfonsoCoreStore};
use std::sync::{Arc, Barrier};
use std::time::Instant;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let samples: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(20);
    let parallelism: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(8);
    assert!(samples > 0 && parallelism > 0);
    let root = prefrontal_core_store::ScratchDir::new("store-startup-probe");
    for prepared in [false, true] {
        if prepared {
            let start = Instant::now();
            copy_migrated_template_for_tests(&dev_descriptor(
                "startup-probe-template",
                root.path().join("prime.db").to_string_lossy(),
            ))
            .unwrap();
            println!(
                "{{\"kind\":\"template_build\",\"milliseconds\":{:.3}}}",
                start.elapsed().as_secs_f64() * 1000.0
            );
        }
        let kind = if prepared { "prepared" } else { "fresh" };
        for width in [1, parallelism] {
            for batch in 0..samples.div_ceil(width) {
                let barrier = Arc::new(Barrier::new(width.min(samples - batch * width)));
                std::thread::scope(|scope| {
                    for index in batch * width..((batch + 1) * width).min(samples) {
                        let barrier = barrier.clone();
                        let path = root.path().join(format!("{kind}-{width}-{index}.db"));
                        scope.spawn(move || {
                        barrier.wait();
                        let start = Instant::now();
                        let descriptor = dev_descriptor(
                            &format!("startup-probe-{width}-{index}"),
                            path.to_string_lossy(),
                        );
                        if prepared {
                            assert!(copy_migrated_template_for_tests(&descriptor).unwrap());
                        }
                        let store = AlfonsoCoreStore::open(&descriptor)
                        .unwrap();
                        println!(
                            "{{\"kind\":\"{kind}\",\"parallelism\":{width},\"sample\":{index},\"milliseconds\":{:.3}}}",
                            start.elapsed().as_secs_f64() * 1000.0
                        );
                        drop(store);
                    });
                    }
                });
            }
        }
    }
}
