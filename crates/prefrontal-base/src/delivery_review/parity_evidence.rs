use super::*;

pub(super) fn render_parity_evidence(claims: &Value) -> String {
    let mut candidates = Vec::new();
    if let Some(summary) = worker_summary(claims) {
        candidates.push(format!("summary: {summary}"));
    }
    if let Some(verified) = claims.get("verified").and_then(Value::as_array) {
        candidates.extend(
            verified
                .iter()
                .filter_map(Value::as_str)
                .map(|line| format!("verified: {}", clean_claim_line(line))),
        );
    }
    if let Some(evidence) = claims
        .get("mutation_evidence")
        .or_else(|| claims.get("mutationEvidence"))
        .and_then(Value::as_array)
    {
        for entry in evidence {
            candidates.push(format!(
                "mutation_evidence: {} | {} | {}",
                claim_field(entry, "control", "control"),
                claim_field(entry, "expected_red", "expectedRed"),
                claim_field(entry, "captured_output", "capturedOutput")
            ));
        }
    }
    let matched = candidates
        .into_iter()
        .filter(|line| is_parity_marker(&line.to_ascii_lowercase()))
        .map(|line| format!("  {line}"))
        .collect::<Vec<_>>();
    if matched.is_empty() {
        "  none reported".to_string()
    } else {
        matched.join("\n")
    }
}
