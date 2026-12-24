/// Why a repository-reading session's plan couldn't be attached to its send.
#[derive(Debug)]
pub enum RepositorySessionPayloadError {
    /// The runner isn't answering, for example while it restarts. Nothing was
    /// sent, so the attempt can wait and try again.
    RunnerUnavailable(String),
    /// A module that the person allowed, and that chats wait for, doesn't answer.
    /// Nothing was sent, and the attempt never goes on without the module.
    ModuleNotReady(String),
    Failed(String),
}

impl std::fmt::Display for RepositorySessionPayloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RunnerUnavailable(cause) => write!(f, "RunnerUnavailable({cause:?})"),
            Self::ModuleNotReady(message) | Self::Failed(message) => f.write_str(message),
        }
    }
}

impl From<String> for RepositorySessionPayloadError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<&str> for RepositorySessionPayloadError {
    fn from(message: &str) -> Self {
        Self::Failed(message.to_owned())
    }
}
