use super::{Skill, AGENTS_SKILLS_DIR};
use serde_json::Value;

/// The source an installer recorded for a skill in a standard folder.
pub(super) fn recorded_source(skill: &Skill) -> Option<String> {
    let skills_dir = skill.root.parent()?;
    if !skills_dir.ends_with(AGENTS_SKILLS_DIR) {
        return None;
    }
    if matches!(
        skill.source.as_str(),
        "shared" | super::resolved::PACKAGE_SOURCE
    ) {
        if let Some(source) = crate::catalog_github_skill::marker_source(&skill.root, &skill.id) {
            return Some(source);
        }
    }
    // The CLI writes locks for the standard folders only, not for legacy
    // bundles that may happen to have the same id as an installed skill.
    let agents_dir = skills_dir.parent()?;
    let lock = match skill.source.as_str() {
        "project" => agents_dir.parent()?.join("skills-lock.json"),
        "shared" => agents_dir.join(".skill-lock.json"),
        _ => return None,
    };
    // vercel-labs/skills: src/local-lock.ts and src/skill-lock.ts key `skills`
    // by installed folder name. Both locks record an optional Git `commit`:
    // https://github.com/vercel-labs/skills/pull/2735
    let lock: Value = serde_json::from_slice(&std::fs::read(lock).ok()?).ok()?;
    let entry = lock.get("skills")?.get(&skill.id)?;
    if entry.get("sourceType")?.as_str()? != "github" {
        return None;
    }
    let repo = entry.get("source")?.as_str()?;
    let (owner, name) = repo.split_once('/')?;
    let valid_segment = |segment: &str| {
        !matches!(segment, "" | "." | "..")
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    };
    if !valid_segment(owner) || !valid_segment(name) {
        return None;
    }
    let commit = entry.get("commit")?.as_str()?;
    if !matches!(commit.len(), 40 | 64) || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("github.com/{repo} at {}", &commit[..7]))
}
