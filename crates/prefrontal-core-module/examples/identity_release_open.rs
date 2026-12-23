//! Copy-only probe of the production `AlfonsoCoreStore::open` selection.
//! Compile with rustc against a normal release store library, not `cargo run
//! --example`: Cargo examples enable the package's test-only fault seams.
use prefrontal_core_store::{open_production_copy, AlfonsoCoreStore};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("expected copy path")?;
    let path = std::path::Path::new(&path).canonicalize()?;
    if path.parent()
        != Some(std::path::Path::new(
            "/private/tmp/identity-rehearsal-2026-10-11",
        ))
    {
        return Err("copy-only path required".into());
    }
    let start = std::time::Instant::now();
    let store = open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open)?;
    assert!(store.is_agent_identity_cut());
    println!(
        "production open: passed; state={:?}; pair={:?}; elapsed_ms={}",
        store.agent_identity_cutover_state()?,
        store.agent_identity_applied_pair()?,
        start.elapsed().as_millis()
    );
    Ok(())
}
