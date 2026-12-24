//! Verbatim-contiguous delivery verifier.
//!
//! Enforces that the module-generated contract block appears verbatim and contiguous
//! in the served prompt bytes for non-waived derived roles at dispatch.

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerbatimDeliveryError {
    MissingBlock { expected_bytes: usize },
}

impl std::fmt::Display for VerbatimDeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingBlock { expected_bytes } => write!(
                f,
                "served bytes do not contain the module-generated contract block ({expected_bytes} bytes) verbatim and contiguously"
            ),
        }
    }
}

impl std::error::Error for VerbatimDeliveryError {}

/// Pure function verifying that `module_generated_block` appears verbatim and contiguous
/// inside `served_bytes`.
pub fn verify_verbatim_contiguous_delivery(
    served_bytes: &str,
    module_generated_block: &str,
) -> Result<(), VerbatimDeliveryError> {
    if module_generated_block.is_empty() {
        return Ok(());
    }
    if served_bytes.contains(module_generated_block) {
        Ok(())
    } else {
        Err(VerbatimDeliveryError::MissingBlock {
            expected_bytes: module_generated_block.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use minijinja::Environment;
    use serde_json::json;

    #[test]
    fn verbatim_contiguous_delivery_succeeds_when_present_verbatim() {
        let contract = "```json\n{\"schema\": \"test-v1\"}\n```";
        let served = format!("SYSTEM PROMPT PREFIX\n\n{contract}\n\nREMAINING PROMPT");
        assert_eq!(
            verify_verbatim_contiguous_delivery(&served, contract),
            Ok(())
        );
    }

    #[test]
    fn verbatim_contiguous_delivery_fails_on_dead_conditional() {
        let mut env = Environment::new();
        env.add_template(
            "role.md",
            "Prefix\n{% if false %}{{ contract }}{% endif %}\nSuffix",
        )
        .unwrap();

        let contract = "```json\n{\"schema\": \"test-v1\"}\n```";
        let rendered = env
            .get_template("role.md")
            .unwrap()
            .render(json!({ "contract": contract }))
            .unwrap();

        assert_eq!(
            verify_verbatim_contiguous_delivery(&rendered, contract),
            Err(VerbatimDeliveryError::MissingBlock {
                expected_bytes: contract.len()
            })
        );
    }

    #[test]
    fn verbatim_contiguous_delivery_fails_on_overridden_inheritance_block() {
        let mut env = Environment::new();
        env.add_template(
            "base.md",
            "Base prefix\n{% block contract_block %}{{ contract }}{% endblock %}\nBase suffix",
        )
        .unwrap();
        env.add_template(
            "child.md",
            "{% extends \"base.md\" %}\n{% block contract_block %}OVERRIDDEN WITHOUT SUPER{% endblock %}",
        )
        .unwrap();

        let contract = "```json\n{\"schema\": \"test-v1\"}\n```";
        let rendered = env
            .get_template("child.md")
            .unwrap()
            .render(json!({ "contract": contract }))
            .unwrap();

        assert_eq!(
            verify_verbatim_contiguous_delivery(&rendered, contract),
            Err(VerbatimDeliveryError::MissingBlock {
                expected_bytes: contract.len()
            })
        );
    }

    #[test]
    fn verbatim_contiguous_delivery_fails_on_truncating_or_reflowing_filter() {
        let mut env = Environment::new();
        env.add_filter("truncate", |v: String, len: usize| -> String {
            v.chars().take(len).collect()
        });
        env.add_filter("reflow", |v: String| -> String { v.replace('\n', " ") });
        env.add_template(
            "role_truncated.md",
            "Prefix\n{{ contract | truncate(15) }}\nSuffix",
        )
        .unwrap();
        env.add_template(
            "role_reflowed.md",
            "Prefix\n{{ contract | reflow }}\nSuffix",
        )
        .unwrap();

        let contract =
            "```json\n{\"Schema\": \"TestAggregatorReplyV1\", \"Details\": [1, 2, 3]}\n```";

        // 1. Truncating filter:
        let rendered_truncated = env
            .get_template("role_truncated.md")
            .unwrap()
            .render(json!({ "contract": contract }))
            .unwrap();
        assert_eq!(
            verify_verbatim_contiguous_delivery(&rendered_truncated, contract),
            Err(VerbatimDeliveryError::MissingBlock {
                expected_bytes: contract.len()
            })
        );

        // 2. Reflowing filter:
        let rendered_reflowed = env
            .get_template("role_reflowed.md")
            .unwrap()
            .render(json!({ "contract": contract }))
            .unwrap();
        assert_eq!(
            verify_verbatim_contiguous_delivery(&rendered_reflowed, contract),
            Err(VerbatimDeliveryError::MissingBlock {
                expected_bytes: contract.len()
            })
        );
    }
}
