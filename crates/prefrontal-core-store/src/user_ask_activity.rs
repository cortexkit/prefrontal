//! Post-commit notifications for head-authored asks addressed to the user.
//! The observer is deliberately nonblocking so a missing ledger notice cannot
//! change the result of an ask transaction.

use std::sync::Arc;

use crate::AlfonsoCoreStore;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserAskActivity {
    Filed {
        request_id: String,
        question: String,
    },
    Answered {
        request_id: String,
        question: String,
        option: Option<String>,
    },
}

pub type UserAskObserver = Arc<dyn Fn(UserAskActivity) + Send + Sync>;

impl AlfonsoCoreStore {
    pub fn set_user_ask_observer(&self, observer: UserAskObserver) {
        *self
            .user_ask_observer
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(observer);
    }

    /// Report a head-authored user ask after its row and head binding commit.
    pub fn record_head_user_ask_filed(&self, request_id: &str, question: &str) {
        self.observe_user_ask(UserAskActivity::Filed {
            request_id: request_id.to_owned(),
            question: question.to_owned(),
        });
    }

    /// Report an answer after its store write commits. Only a selected option
    /// label is accepted; free-text and form values have no field in this event.
    pub fn record_head_user_ask_answered(
        &self,
        request_id: &str,
        question: &str,
        option: Option<&str>,
    ) {
        self.observe_user_ask(UserAskActivity::Answered {
            request_id: request_id.to_owned(),
            question: question.to_owned(),
            option: option.map(str::to_owned),
        });
    }

    pub(crate) fn observe_user_ask(&self, activity: UserAskActivity) {
        let observer = self
            .user_ask_observer
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if let Some(observer) = observer {
            observer(activity);
        }
    }
}
