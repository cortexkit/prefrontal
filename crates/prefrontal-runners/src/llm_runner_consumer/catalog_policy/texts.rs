//! What a session reads when its work continues after the model catalog it ran
//! on was withdrawn and then trusted again.
//!
//! A run can be stopped between two tool calls, so every text for a session
//! that uses tools says that finished calls already ran or that earlier work
//! counts. Otherwise a model may repeat an edit or a message.

use super::CatalogContinuationTexts;

impl CatalogContinuationTexts {
    pub fn standard() -> Self {
        Self {
            head: "Your last turn stopped before it finished, because CortexKit's model list was withdrawn while you worked. The list is trusted again, so this message continues that turn. Tool calls that finished have already run. Pick up the work that turn was doing. If it is already done or no longer needed, say so in one line and stop.".into(),
            worker: "Your run stopped because CortexKit's model list was withdrawn while you worked. The list is trusted again. Tool calls that finished have already run, so check your checkout (git status, git log, the files you were changing) before you repeat one. Continue the task from where you stopped, and don't start over.".into(),
            lane: "Your lookup stopped because CortexKit's model list was withdrawn while you worked. The list is trusted again. What you have read so far is above. Continue from there without repeating searches or reads, and submit your answer as before.".into(),
            seat: "Your review stopped because CortexKit's model list was withdrawn while you worked. The list is trusted again. Your work so far is above, and everything you recorded still counts, so don't record it again. Continue from where you stopped in this same session, and submit your result as before.".into(),
            gather: "Your evidence gathering stopped because CortexKit's model list was withdrawn while you worked. The list is trusted again. What you have gathered so far is above. Continue from there without repeating searches or reads, and submit the evidence as before.".into(),
            summary: "Your summary stopped because CortexKit's model list was withdrawn before you submitted it. The list is trusted again. Everything you need is above. Finish the summary and submit it as before.".into(),
        }
    }
}
