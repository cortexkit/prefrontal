//! Resolve ask autonomy from the applied settings of the caller.

use super::*;

#[cfg(test)]
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
struct AutonomyConfigFile {
    #[serde(default)]
    autonomy: Option<AutonomyBlock>,
}

/// A missing level inherits; an explicit zero always waits for an answer.
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
struct AutonomyBlock {
    #[serde(default)]
    level: Option<f64>,
}

#[cfg(test)]
fn read_autonomy_block(path: &Path) -> Result<Option<AutonomyBlock>, String> {
    let doc = match std::fs::read_to_string(path) {
        Ok(doc) => doc,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("reading {}: {e}", path.display())),
    };
    // Errors lead with FILE:LINE:COL so whoever sees the line first can open
    // the exact spot; serde reports "at line L column C" and the position is
    // lifted into the prefix.
    let json = subc_jsonc::jsonc_to_json(&doc)
        .map_err(|e| format!("{}: invalid jsonc: {e}", path.display()))?;
    let parsed: AutonomyConfigFile = serde_json::from_str(&json).map_err(|e| {
        let position = prefrontal_core_module::jsonc::serde_position(&e.to_string());
        match position {
            Some((line, column)) => format!("{}:{line}:{column}: {e}", path.display()),
            None => format!("{}: {e}", path.display()),
        }
    })?;
    Ok(parsed.autonomy)
}

#[cfg(test)]
fn merge_autonomy_blocks(
    base: Option<AutonomyBlock>,
    over: Option<AutonomyBlock>,
) -> Option<AutonomyBlock> {
    match (base, over) {
        (None, None) => None,
        (Some(b), None) => Some(b),
        (None, Some(o)) => Some(o),
        (Some(mut b), Some(o)) => {
            if o.level.is_some() {
                b.level = o.level;
            }
            Some(b)
        }
    }
}

#[cfg(test)]
fn merged_autonomy_from_paths(
    global: &Path,
    project: Option<&Path>,
) -> Result<Option<AutonomyBlock>, String> {
    let global_block = read_autonomy_block(global)?;
    let project_block = match project {
        Some(path) => read_autonomy_block(path)?,
        None => None,
    };
    Ok(merge_autonomy_blocks(global_block, project_block))
}

pub(super) fn resolve_autonomy_source(
    project_root: Option<&Path>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    let effective = prefrontal_core_module::core_config::applied::process_effective(project_root)
        .map_err(|refusal| refusal.message())?;
    let block = effective
        .get("autonomy")
        .map(|value| serde_json::from_value(value.clone()).map_err(|error| error.to_string()))
        .transpose()?;
    resolve_autonomy_block(block)
}

pub(super) fn resolve_filing_autonomy(
    level: Result<Option<f64>, String>,
    inherit: impl FnOnce() -> Result<(AutonomyConfig, SilenceConstants), String>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    use prefrontal_core::ask::AutonomyGuarantee;
    match level? {
        Some(a) if (0.0..=1.0).contains(&a) => Ok((
            AutonomyConfig {
                a,
                guarantee: if a == 0.0 {
                    AutonomyGuarantee::AlwaysBlock
                } else {
                    AutonomyGuarantee::Graded
                },
            },
            DEFAULT_SILENCE_CONSTANTS,
        )),
        Some(_) => Err("invalid_filing_autonomy_level".into()),
        None => inherit(),
    }
}

#[cfg(test)]
pub(super) fn resolve_autonomy_source_from_paths(
    global: &Path,
    project: Option<&Path>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    resolve_autonomy_block(merged_autonomy_from_paths(global, project)?)
}

fn resolve_autonomy_block(
    block: Option<AutonomyBlock>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    let level = block.and_then(|b| b.level).unwrap_or(0.0);
    if !(0.0..=1.0).contains(&level) {
        return Err("The unanswered-question setting must be between 0 and 1.".into());
    }
    let mut autonomy = prefrontal_core::ask::resolve_autonomy(None);
    if level > 0.0 {
        autonomy.a = level;
        autonomy.guarantee = prefrontal_core::ask::AutonomyGuarantee::Graded;
    }
    Ok((autonomy, DEFAULT_SILENCE_CONSTANTS))
}
