//! The state that closed an ask, read for `ask_not_open` refusals.

use prefrontal_core::ask::types::AskRequest;
use rusqlite::{params, Connection, OptionalExtension};

/// The state that closed an ask, with the time it closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskClosedState {
    Answered {
        at_ms: i64,
    },
    Dismissed {
        at_ms: i64,
        /// The person dismissed it from an app; otherwise its asker did.
        by_person: bool,
    },
    Canceled {
        at_ms: i64,
    },
    /// The silence policy ran out and the asker proceeded with its default.
    Proceeded {
        at_ms: i64,
    },
}

impl AskClosedState {
    /// A plain verb phrase naming the state, such as "was dismissed at 2026-05-01T09:30:00Z".
    pub fn describe(&self) -> String {
        match self {
            Self::Answered { at_ms } => {
                format!("was already answered at {}", format_at_ms(*at_ms))
            }
            Self::Dismissed {
                at_ms,
                by_person: true,
            } => format!("was dismissed by the person at {}", format_at_ms(*at_ms)),
            // The asker's own dismiss can run before another call it wrote
            // earlier in the same response, which then reads as someone else
            // closing the ask.
            Self::Dismissed {
                at_ms,
                by_person: false,
            } => format!(
                "was dismissed by its asker at {}; a dismiss sent in the same response as this call may have run first",
                format_at_ms(*at_ms)
            ),
            Self::Canceled { at_ms } => format!("was cancelled at {}", format_at_ms(*at_ms)),
            Self::Proceeded { at_ms } => format!(
                "expired at {}: its silence window ran out and the asker proceeded with the default",
                format_at_ms(*at_ms)
            ),
        }
    }
}

fn format_at_ms(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| format!("{at_ms} ms"))
}

/// The state that closed `request`, or `None` while it is still open. An answer
/// wins over a later cancellation; a cancellation that recorded `dismissed` was
/// the asker or operator closing the question, any other is the task ending.
pub(crate) fn ask_closed_state_conn(
    connection: &Connection,
    request: &AskRequest,
) -> rusqlite::Result<Option<AskClosedState>> {
    if let Some(at_ms) = request.answered_at {
        return Ok(Some(AskClosedState::Answered { at_ms }));
    }
    if let Some(at_ms) = request.canceled_at {
        let (resolution, operator_dismissed): (Option<String>, Option<i64>) = connection
            .query_row(
                "SELECT resolution, operator_dismissed FROM ask_requests WHERE request_id=?1",
                params![request.request_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .unwrap_or((None, None));
        return Ok(Some(if resolution.as_deref() == Some("dismissed") {
            AskClosedState::Dismissed {
                at_ms,
                by_person: operator_dismissed.unwrap_or(0) != 0,
            }
        } else {
            AskClosedState::Canceled { at_ms }
        }));
    }
    Ok(request
        .auto_proceeded_at
        .map(|at_ms| AskClosedState::Proceeded { at_ms }))
}
