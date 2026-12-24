use serde_json::{json, Value};

#[derive(Debug, PartialEq, Eq)]
pub enum SayError {
    InvalidArguments,
    PathNotFound { path: String },
    PathNotRegularFile { path: String },
    PathOutsideReadableFolders { path: String },
    PathReadFailed { path: String },
    FileTooLarge { path: String, limit: u64 },
    InvalidImage { source: String },
    UnknownArtifact { id: String },
    UnsealedArtifact { id: String },
    ArtifactReadFailed { id: String },
    BadUrl { url: String },
    UnregisteredRepo { repo: String },
    UnknownCommit { commit: String },
    UnknownRange { range: String },
    DiffFailed,
    DiffTooLarge { repo: String, limit: u64 },
    PrDiffUnsupported { repo: String, pr: i64 },
    CallKeyRequired,
    NotAHead,
    ProbeRefused,
    ReplyUnavailable,
    NoticeFailed,
    MediaStoreFailed,
}

impl SayError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArguments => "say_invalid_arguments",
            Self::PathNotFound { .. } => "say_path_not_found",
            Self::PathNotRegularFile { .. } => "say_path_not_regular_file",
            Self::PathOutsideReadableFolders { .. } => "say_path_outside_readable_folders",
            Self::PathReadFailed { .. } => "say_path_read_failed",
            Self::FileTooLarge { .. } => "say_file_too_large",
            Self::InvalidImage { .. } => "say_invalid_image",
            Self::UnknownArtifact { .. } => "say_unknown_artifact",
            Self::UnsealedArtifact { .. } => "say_unsealed_artifact",
            Self::ArtifactReadFailed { .. } => "say_artifact_read_failed",
            Self::BadUrl { .. } => "say_bad_url",
            Self::UnregisteredRepo { .. } => "say_unregistered_repo",
            Self::UnknownCommit { .. } => "say_unknown_commit",
            Self::UnknownRange { .. } => "say_unknown_range",
            Self::DiffFailed => "say_diff_failed",
            Self::DiffTooLarge { .. } => "say_diff_too_large",
            Self::PrDiffUnsupported { .. } => "say_pr_diff_unsupported",
            Self::CallKeyRequired => "say_call_key_required",
            Self::NotAHead => "say_not_a_head",
            Self::ProbeRefused => "say_probe_refused",
            Self::ReplyUnavailable => "say_reply_unavailable",
            Self::NoticeFailed => "say_notice_failed",
            Self::MediaStoreFailed => "say_media_store_failed",
        }
    }

    pub fn text(&self) -> String {
        const UNSENT: &str = "Nothing was sent.";
        match self {
            Self::InvalidArguments => format!("say takes text, and optionally reply_to, quote, up to 8 media items, level, and key with done. done needs a key; a key is at most 64 characters. {UNSENT}"),
            Self::PathNotFound { path } => format!("No file at {path}. Check the path, then send again. {UNSENT}"),
            Self::PathNotRegularFile { path } => format!("{path} isn't a regular file, so it can't be attached. Attach a file, not a folder or link. {UNSENT}"),
            Self::PathOutsideReadableFolders { path } => format!("{path} is outside your project folder, and say attaches only files inside it, even ones your other tools can read. Copy the file into your project folder, then send again. {UNSENT}"),
            Self::PathReadFailed { path } => format!("{path} couldn't be read. {UNSENT}"),
            Self::FileTooLarge { path, limit } => format!("{path} is larger than the {limit}-byte limit for an attachment. Attach a smaller file or a link. {UNSENT}"),
            Self::InvalidImage { source } => format!("{source} looks like an image but couldn't be decoded, so its size is unknown. Attach it as a file or fix the image. {UNSENT}"),
            Self::UnknownArtifact { id } => format!("No artifact {id}. {UNSENT}"),
            Self::UnsealedArtifact { id } => format!("Artifact {id} isn't finished yet, so it can't be attached. {UNSENT}"),
            Self::ArtifactReadFailed { id } => format!("Artifact {id} couldn't be read. {UNSENT}"),
            Self::BadUrl { url } => format!("{url} isn't a web address the apps can open (http or https). {UNSENT}"),
            Self::UnregisteredRepo { repo } => format!("{repo} isn't a registered checkout you can read, so no diff was made. Name the repository by its folder. {UNSENT}"),
            Self::UnknownCommit { commit } => format!("No commit {commit} in that repository. {UNSENT}"),
            Self::UnknownRange { range } => format!("The range {range} doesn't resolve to two commits in that repository. Use base..head. {UNSENT}"),
            Self::DiffFailed => format!("The diff couldn't be made. {UNSENT}"),
            Self::DiffTooLarge { repo, limit } => format!("The diff in {repo} is larger than the {limit}-byte limit. Narrow the commit range, or link the change instead. {UNSENT}"),
            Self::PrDiffUnsupported { repo, pr } => format!("Pull request diffs aren't supported yet ({repo} #{pr}). Attach the commit range, or link the pull request. {UNSENT}"),
            Self::CallKeyRequired => format!("This call carries no call key, so a retry couldn't be told apart from a new message. {UNSENT}"),
            Self::NotAHead => format!("Only an agent head talks to the user with say. {UNSENT}"),
            Self::ProbeRefused => format!("This probe agent can't message the user. {UNSENT}"),
            Self::ReplyUnavailable => format!("The result of an earlier send with this call couldn't be read. Check the chat before sending again."),
            Self::NoticeFailed => format!("The message couldn't be stored for the user. {UNSENT} Send it again."),
            Self::MediaStoreFailed => format!("An attachment couldn't be stored. {UNSENT}"),
        }
    }

    pub fn detail(&self) -> Option<Value> {
        Some(match self {
            Self::PathNotFound { path }
            | Self::PathNotRegularFile { path }
            | Self::PathOutsideReadableFolders { path }
            | Self::PathReadFailed { path } => json!({"path": path}),
            Self::FileTooLarge { path, limit } => json!({"path": path, "limit": limit}),
            Self::InvalidImage { source } => json!({"source": source}),
            Self::UnknownArtifact { id }
            | Self::UnsealedArtifact { id }
            | Self::ArtifactReadFailed { id } => json!({"artifact_id": id}),
            Self::BadUrl { url } => json!({"url": url}),
            Self::UnregisteredRepo { repo } => json!({"repo": repo}),
            Self::UnknownCommit { commit } => json!({"commit": commit}),
            Self::UnknownRange { range } => json!({"range": range}),
            Self::DiffTooLarge { repo, limit } => json!({"repo": repo, "limit": limit}),
            Self::PrDiffUnsupported { repo, pr } => json!({"repo": repo, "pr": pr}),
            _ => return None,
        })
    }
}
