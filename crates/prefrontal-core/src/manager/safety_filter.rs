//! The note after a provider's safety filter blocked a reply.

/// What a head or a worker reads as its next turn. It asks for other words only once: when the
/// turn that this note started is blocked as well, no second note follows.
pub const NOTE: &str = "The provider's safety filter blocked your last reply, so nobody saw it. Go on with the task from where you were, and word the next step differently. If the step itself is what the filter objects to, leave it out and say so.";
