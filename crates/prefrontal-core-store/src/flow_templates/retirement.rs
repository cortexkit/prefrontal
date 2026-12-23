use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::params;

#[derive(Debug)]
pub struct TemplateRetirementCandidate {
    pub flow_id: String,
    pub agent_id: String,
    pub agent_deleted: bool,
}

// Start with the index on (template, version), then look up catalog state for
// this agent and package. The choice is stored under the catalog package name
// (@scope/name), the copy under the name Automations gives it (scope--name).
// A deleted agent no longer needs a replacement copy.
const CANDIDATES: &str = "
    SELECT i.flow_id, i.agent_id, a.terminal_reason IS 'deleted'
    FROM flow_template_instance i
    JOIN agent a ON a.agent_id = i.agent_id
    WHERE i.template = ?1 AND i.state = 'live'
      AND (?3 IS NULL OR i.flow_id = ?3)
      AND NOT EXISTS (SELECT 1 FROM persona_flow_binding b WHERE b.flow_id = i.flow_id)
      AND (a.terminal_reason = 'deleted' OR (
          a.terminal_reason IS NULL AND EXISTS (
              SELECT 1 FROM agent_catalog_flow_desired d
              JOIN agent_catalog_flow_copy c
                ON c.agent_id = d.agent_id AND c.package = ?4
              WHERE d.agent_id = i.agent_id AND d.package = ?2
                AND d.desired = 'on' AND d.last_state = 'ensured' AND c.state = 'ensured'
          )
      ))";

impl AlfonsoCoreStore {
    /// Find unbound, live instances that could be retired. Callers must also
    /// check the current persona before ending an instance of a live agent.
    pub fn flow_template_retirement_candidates(
        &self,
        template: &str,
        catalog_package: &str,
        copy_name: &str,
        flow_id: Option<&str>,
    ) -> Result<Vec<TemplateRetirementCandidate>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(CANDIDATES)?
                .query_map(
                    params![template, catalog_package, flow_id, copy_name],
                    |row| {
                        Ok(TemplateRetirementCandidate {
                            flow_id: row.get(0)?,
                            agent_id: row.get(1)?,
                            agent_deleted: row.get(2)?,
                        })
                    },
                )?
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    #[test]
    fn template_retirement_query_uses_the_template_and_catalog_indexes() {
        let dir = ScratchDir::new("template-retirement-plan");
        let store = open_migrated_for_tests(&dev_descriptor(
            "template-retirement",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let plan = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {CANDIDATES}"))?
                    .query_map(
                        params![
                            "docs-proposals",
                            "@cortexkit/flow-docs-proposals",
                            None::<&str>,
                            "cortexkit--flow-docs-proposals"
                        ],
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .join("\n");
        println!("{plan}");
        assert!(
            plan.contains("flow_template_instance_version (template=?)"),
            "{plan}"
        );
        for alias in ["d", "c"] {
            assert!(
                plan.contains(&format!(
                    "SEARCH {alias} USING PRIMARY KEY (agent_id=? AND package=?)"
                )),
                "{plan}"
            );
        }
        assert!(plan.contains("SEARCH b USING COVERING INDEX"), "{plan}");
    }
}
