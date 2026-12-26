//! What Automations tells an agent about the approval cards of its automations: which ones
//! still need attention after its move, and how the user answered the card of one it wrote.
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::{flow_owner_cards::OwnerCardsOutcome, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::Value;
use std::borrow::Cow;
use std::fmt::Write as _;

use crate::{bus::event_readers::ReadFailure, flow_relay::BASAL_PRINCIPAL};

pub const CAPABILITY: &str = "flow-owner-cards/v1";

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Request {
    WaitingAfterMove(Notice),
    Approved(Notice),
    Declined(Notice),
    CardEnded(Notice),
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct Notice {
    notice_id: String,
    agent_id: String,
    #[serde(rename = "at_ms")]
    _at_ms: i64,
    flows: Vec<OwnFlow>,
    #[serde(default)]
    more: u64,
}

#[derive(Deserialize)]
struct OwnFlow {
    flow_id: String,
    title: String,
    /// Always there for an automation that waits after a move.
    reason: Option<String>,
    package: Option<String>,
}

impl Request {
    /// The answer to a card changes nothing that the agent has to act on at once, so it comes
    /// along with the agent's next wake.
    fn into_parts(self) -> Option<(Notice, String, Attention)> {
        let (notice, text, attention) = match self {
            Self::WaitingAfterMove(notice) => {
                let text = notice.render_waiting();
                (notice, text, Attention::Wake)
            }
            Self::Approved(notice) => {
                let text = notice.render_answers(|name, reason| match reason {
                    Some("paused") => format!("The user approved your automation {name}. It's paused and runs once it's resumed."),
                    _ => format!("The user approved your automation {name}; it runs now."),
                });
                (notice, text, Attention::Ride)
            }
            Self::Declined(notice) => {
                let text = notice.render_answers(|name, reason| match reason {
                    Some("key_missing") => format!("Your automation {name} stays off, because the key it needs wasn't approved."),
                    _ => format!("The user declined your automation {name}. It stays off; if they want it after all, install a new version of it."),
                });
                (notice, text, Attention::Ride)
            }
            Self::CardEnded(notice) => {
                let text = notice.render_answers(|name, _| {
                    format!("The approval card of your automation {name} ended without an answer. Install it again to ask the user once more.")
                });
                (notice, text, Attention::Ride)
            }
            Self::Unknown => return None,
        };
        Some((notice, text, attention))
    }
}

impl Notice {
    fn validate(&self) -> Result<(), &'static str> {
        fn valid_id(id: &str) -> bool {
            !id.is_empty() && !id.chars().any(char::is_control)
        }
        if !(1..=20).contains(&self.flows.len()) {
            return Err("flows must have 1 to 20 entries");
        }
        if !valid_id(&self.notice_id)
            || !valid_id(&self.agent_id)
            || self.flows.iter().any(|flow| !valid_id(&flow.flow_id))
        {
            return Err("ids must be non-empty without control characters");
        }
        Ok(())
    }

    fn render_answers(&self, words: impl Fn(&str, Option<&str>) -> String) -> String {
        let lines: Vec<_> = self
            .flows
            .iter()
            .map(|flow| {
                words(
                    &format!("\"{}\"", flow.shown_title()),
                    flow.reason.as_deref(),
                )
            })
            .collect();
        lines.join("\n")
    }

    fn render_waiting(&self) -> String {
        let total = u128::from(self.more) + self.flows.len() as u128;
        let count = if total == 1 {
            "one".to_owned()
        } else {
            total.to_string()
        };
        let mut text = format!(
            "After your move to this computer, {count} of your automations can't run yet:\n"
        );
        for flow in &self.flows {
            writeln!(text, "- {}: {}.", flow.shown_title(), flow.words())
                .expect("writing to a String cannot fail");
        }
        if self.more > 0 {
            writeln!(text, "- and {} more.", self.more).expect("writing to a String cannot fail");
        }
        text.push_str(r#"flow(action="list") shows all of them with the details."#);
        text
    }
}

impl OwnFlow {
    fn shown_title(&self) -> String {
        sanitize_wake_value(&self.title).chars().take(80).collect()
    }

    fn words(&self) -> Cow<'static, str> {
        let reason = self.reason.as_deref().unwrap_or_default();
        let words = match reason {
            "waits_for_card" => {
                "its approval card has no answer yet; the user finds it under Approvals"
            }
            "waits_for_key" => {
                "a key that it needs isn't confirmed yet; it starts by itself once the key is there"
            }
            "key_missing" => {
                "a key that it needs wasn't granted; add the key, then install a new version of the automation"
            }
            "declined" => {
                "the user declined its approval card; if they want it after all, install a new version of it"
            }
            "card_ended" => {
                "its approval card ended without an answer; install the automation again to ask the user once more"
            }
            "not_ready" => "Automations couldn't check it yet; it tries again by itself",
            "cant_run_here" => "it can't be installed on this computer",
            "settings_dont_fit" => "its settings don't fit on this computer",
            "other_code" | "package_missing" => {
                let package = self.package.as_deref().map_or_else(String::new, |name| {
                    format!("{} ", sanitize_wake_value(name))
                });
                let ending = if reason == "other_code" {
                    "has other code under the same version here; ask the user to update that package in the Catalog"
                } else {
                    "isn't installed here; ask the user to install it from the Catalog, and the automation starts by itself"
                };
                return format!("its package {package}{ending}").into();
            }
            _ => "it waits for something that this message can't name",
        };
        words.into()
    }
}

pub fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    params: Value,
    now: i64,
) -> Result<(), ReadFailure> {
    if principal != Some(BASAL_PRINCIPAL) {
        return Err(ReadFailure::Permanent);
    }
    let request: Request = serde_json::from_value(params).map_err(|_| ReadFailure::Permanent)?;
    let Some((notice, text, attention)) = request.into_parts() else {
        tracing::info!("flow owner cards ignored: unknown notice kind");
        return Ok(());
    };
    notice.validate().map_err(|_| ReadFailure::Permanent)?;
    let outcome = store
        .commit_flow_owner_cards(&notice.notice_id, &notice.agent_id, text, attention, now)
        .map_err(|error| ReadFailure::Retry(error.to_string()))?;
    let reason = match outcome {
        OwnerCardsOutcome::Recorded => return Ok(()),
        OwnerCardsOutcome::UnknownAgent => {
            return Err(ReadFailure::Retry("Fonso is not in the store yet".into()));
        }
        OwnerCardsOutcome::Moving => {
            return Err(ReadFailure::Retry(
                "Fonso's move is still in progress".into(),
            ));
        }
        OwnerCardsOutcome::InboxRefused(code) => {
            return Err(ReadFailure::Retry(format!(
                "inbox refused flow owner cards: {code}"
            )));
        }
        OwnerCardsOutcome::Retired => "Fonso is retired",
        OwnerCardsOutcome::NotLocal => "Fonso does not live on this computer",
    };
    tracing::info!(notice_id = %sanitize_wake_value(&notice.notice_id), agent_id = %sanitize_wake_value(&notice.agent_id), %reason, "flow owner cards ignored");
    Ok(())
}
