use std::{
    io,
    path::{Path, PathBuf},
};

use cortexkit_doctor::FindingId;
use cortexkit_doctor_conformance::{Adapter, Liveness, Outcome};

struct PrefrontalDoctor {
    program: PathBuf,
    fixable: FindingId,
    liveness: Option<Liveness>,
}

impl Adapter for PrefrontalDoctor {
    fn program(&self) -> &Path {
        &self.program
    }

    fn seed(&mut self, data: &Path, config: &Path) -> io::Result<()> {
        let module = data.join("cortexkit").join(prefrontal_core::MODULE_ID);
        let settings = config.join("cortexkit");
        std::fs::create_dir_all(&module)?;
        std::fs::create_dir_all(&settings)?;
        std::fs::write(settings.join("prefrontal.jsonc"), "{}")?;
        let store = module.join("store.db");
        rusqlite::Connection::open(&store)
            .and_then(|connection| {
                connection.execute_batch(
                    "CREATE TABLE doctor_seed(value TEXT); INSERT INTO doctor_seed VALUES('seed');",
                )
            })
            .map_err(io::Error::other)?;
        // The fixable finding is present before the conformance stand-in starts.
        std::fs::write(
            module.join("boot-strikes.json"),
            r#"{"attempts":[{"at_ms":10,"phase":"breaker","error":"conformance fixture","first_failure_at_ms":10,"store_damaged":true}],"breaker_tripped_at_ms":20}"#,
        )?;

        let descriptor = prefrontal_core_store::production_descriptor(store.to_string_lossy());
        drop(cortexkit_store::acquire_store_lease(&descriptor).map_err(io::Error::other)?);
        let lease = std::fs::read_dir(&module)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|path| path.extension().and_then(|part| part.to_str()) == Some("lease"))
            .ok_or_else(|| io::Error::other("seed store lease is missing"))?;
        self.liveness = Some(Liveness::FlockFile(
            lease
                .strip_prefix(data)
                .map_err(io::Error::other)?
                .to_path_buf(),
        ));
        for suffix in ["store.db-wal", "store.db-shm"] {
            if module.join(suffix).exists() {
                return Err(io::Error::other(format!(
                    "closed seed store left {suffix} behind"
                )));
            }
        }
        Ok(())
    }

    fn fixable_id(&self) -> Option<&FindingId> {
        Some(&self.fixable)
    }

    fn needs_stop_id(&self) -> Option<&FindingId> {
        Some(&self.fixable)
    }

    fn liveness(&self) -> Option<&Liveness> {
        self.liveness.as_ref()
    }

    fn non_prompting(&self) -> bool {
        true
    }
}

#[test]
fn doctor_v1_conformance() {
    let mut adapter = PrefrontalDoctor {
        program: prefrontal_test_support::stage_test_binary(Path::new(env!(
            "CARGO_BIN_EXE_ck-prefrontal"
        ))),
        fixable: FindingId::new("boot.strikes_tripped").unwrap(),
        liveness: None,
    };
    let results = cortexkit_doctor_conformance::run(&mut adapter);
    let names = results.iter().map(|result| result.name).collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "output.valid",
            "check.read_only",
            "check.full",
            "check.unasked_members",
            "fix.stale_digest",
            "fix.module_running",
            "fix.no_presence_prompt",
            "fix.full_recheck",
            "fix.no_change_on_refusal",
            "manifest.valid",
            "manifest.digest",
            "cli.help",
        ]
    );
    for result in &results {
        let expected_skip = matches!(
            (result.name, &result.outcome),
            ("fix.full_recheck", Outcome::Skipped { .. })
        );
        assert!(
            expected_skip || matches!(result.outcome, Outcome::Passed),
            "{}: {:?}",
            result.name,
            result.outcome
        );
    }
}
