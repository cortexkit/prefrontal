/// What the parent-ask reminder sweep should do with one pending ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionReminderGate {
    /// Not a permission ask, or a permission ask its head can answer and that
    /// still blocks the worker: remind on the usual cadence.
    Remind,
    /// The worker has moved on (a new run, a commit, a declaration or an admitted
    /// head steer released its wait), so a reminder asks for a moot decision.
    Moot,
}
