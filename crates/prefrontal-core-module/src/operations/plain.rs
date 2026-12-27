pub(super) const AGENT_PROJECT_FACTS: &str =
    "names, ids, labels, avatars and folders of Fonsos and projects, no text";
pub(super) const ID_LOOKUP: &str =
    "a state, a count or a list of ids for something the caller already has the id of";
pub(super) const CAPABILITIES: &str = "what the module or a harness can do, no data";
pub(super) const APPROVAL_RULES: &str =
    "rules for approvals, which other modules ask for; they hold no conversation text";
pub(super) const MODULE_HEALTH: &str =
    "for the terminal: the module's own health and what a restart would interrupt";
#[cfg(feature = "test-support")]
pub(super) const TEST_SEAMS: &str =
    "test seams, which refuse every caller unless the module is started for a test";
pub(super) const SESSION_DESCRIPTION: &str = "ids and names for a session whose random scope ref the caller names; only a module that serves the session gets to know the ref";
