/// Why a repository-reading session's plan couldn't be attached to its send.
#[derive(Debug)]
pub enum RepositorySessionPayloadError {
    /// The runner isn't answering, for example while it restarts. Nothing was
    /// sent, so the attempt can wait and try again.
    RunnerUnavailable(String),
    Failed(String),
}

impl std::fmt::Display for RepositorySessionPayloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RunnerUnavailable(cause) => write!(f, "RunnerUnavailable({cause:?})"),
            Self::Failed(message) => f.write_str(message),
        }
    }
}
