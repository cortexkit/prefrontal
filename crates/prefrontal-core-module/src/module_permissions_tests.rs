use std::sync::Arc;

use serde_json::json;
use subc_protocol::scope::ScopeStamp;

use super::*;
use crate::consent_client::{ConsentCatalog, ConsentTransport};

#[path = "module_permissions_tests/problems.rs"]
mod problem_rows;
#[path = "module_permissions_tests/samples.rs"]
mod samples;
#[path = "module_permissions_tests/served.rs"]
mod served;

const GUARD: &str = "key-guard";

/// Approvals as far as these cards need it: one card for a `dedup_key`, and
/// the person's answers.
struct Approvals {
    declares: Mutex<Vec<&'static str>>,
    refuse_words: Mutex<bool>,
    cards: Mutex<Vec<Value>>,
    answered: tokio::sync::Notify,
    calls: Mutex<Vec<Value>>,
}

impl Approvals {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            declares: Mutex::new(["consent/v1"].into_iter().chain(NEEDED).collect()),
            refuse_words: Mutex::default(),
            cards: Mutex::default(),
            answered: tokio::sync::Notify::default(),
            calls: Mutex::default(),
        })
    }

    fn open(&self) -> Vec<Value> {
        let cards = self.cards.lock().unwrap();
        let open = cards.iter().filter(|card| card["state"] == "pending");
        open.cloned().collect()
    }

    fn answer(&self, choice: &str, verified: bool) {
        let mut cards = self.cards.lock().unwrap();
        let card = cards
            .iter_mut()
            .find(|card| card["state"] == "pending")
            .expect("an open card");
        card["state"] = json!("answered");
        card["answered_choice_id"] = json!(choice);
        card["answered_at_ms"] = json!(11_000);
        if verified {
            card["presence"] = json!("verified");
        }
        self.answered.notify_one();
    }

    fn filings(&self) -> Vec<Value> {
        let calls = self.calls.lock().unwrap();
        let filings = calls
            .iter()
            .filter(|call| call["method"] == "consent.request");
        filings.map(|call| call["params"].clone()).collect()
    }
}

#[async_trait]
impl ConsentTransport for Approvals {
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
        let declares = self.declares.lock().unwrap().clone();
        if declares.is_empty() {
            return Ok(ConsentCatalog::default());
        }
        Ok(ConsentCatalog::from_modules(&[
            json!({"module_id":"cingulate","capabilities":{"provides":declares}}),
        ]))
    }

    async fn call(
        &self,
        _: &str,
        scope: Option<&ScopeStamp>,
        body: Value,
    ) -> Result<Value, ErrorBody> {
        assert!(scope.is_none(), "these cards name no agent");
        self.calls.lock().unwrap().push(body.clone());
        let params = &body["params"];
        if body["method"] == "consent.await" {
            assert!(params["timeout_ms"].is_u64());
            self.answered.notified().await;
        }
        let mut cards = self.cards.lock().unwrap();
        if body["method"] == "consent.request" {
            if params.get("words").is_some() && *self.refuse_words.lock().unwrap() {
                return Err(ErrorBody::new(
                    "elicitation_invalid_request",
                    "words_incomplete",
                ));
            }
            let same = cards.iter().position(|card| {
                card["state"] == "pending" && card["dedup_key"] == params["dedup_key"]
            });
            if let Some(same) = same {
                if cards[same]["filing"] == *params {
                    return Ok(json!({"result":{"elicitation_id":cards[same]["elicitation_id"]}}));
                }
                cards[same]["state"] = json!("withdrawn");
            }
            let id = format!("el_{}", cards.len() + 1);
            cards.push(
                json!({"elicitation_id":id,"state":"pending","filing":params,
                "dedup_key":params["dedup_key"]}),
            );
            return Ok(json!({"result":{"elicitation_id":id}}));
        }
        let card = cards
            .iter_mut()
            .find(|card| card["elicitation_id"] == params["elicitation_id"])
            .ok_or_else(|| ErrorBody::new("elicitation_not_found", "gone"))?;
        if body["method"] == "consent.withdraw" && card["state"] == "pending" {
            card["state"] = json!("withdrawn");
        }
        Ok(json!({"result":card}))
    }
}

struct Installed;

#[async_trait]
impl ModuleFacts for Installed {
    async fn path(&self, module: &str) -> Result<Option<String>, String> {
        Ok(Some(format!("/Applications/{module}")))
    }

    fn required_by(&self, _: &str) -> Option<Vec<String>> {
        Some(Vec::new())
    }
}

struct Computer {
    _scratch: prefrontal_core_store::ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    approvals: Arc<Approvals>,
    client: ConsentClient,
    state: State,
}

impl Computer {
    fn new(label: &str) -> Self {
        let scratch = prefrontal_core_store::ScratchDir::new(label);
        let descriptor = prefrontal_core_store::dev_descriptor(
            label,
            scratch.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let approvals = Approvals::new();
        Self {
            _scratch: scratch,
            client: ConsentClient::new(store.clone(), approvals.clone()).unwrap(),
            store,
            approvals,
            state: State::default(),
        }
    }

    /// Prefrontal starts again with the same store.
    fn restart(&mut self) {
        self.state = State::default();
        self.client = ConsentClient::new(self.store.clone(), self.approvals.clone()).unwrap();
    }

    fn offer_card_words(&self) {
        self.store
            .adopt_daemon_machine_id("10000000000000000000000000000000", 1)
            .unwrap();
        self.approvals.declares.lock().unwrap().push(CARD_WORDS);
    }

    /// Whether all plans have to be composed again.
    async fn pass(&self, modules: Vec<Value>) -> bool {
        self.changes(modules).await.policy
    }

    async fn changes(&self, modules: Vec<Value>) -> Changed {
        let catalog = RawCatalog {
            modules,
            complete: Some(true),
        };
        Pass {
            store: &self.store,
            approvals: Some(&self.client),
            known: &Installed,
            computer: "example-mac",
            now: 10_000,
        }
        .run(&self.state, &catalog)
        .await
        .unwrap()
    }

    fn row(&self) -> ModuleHookPermission {
        self.store.module_hook_permission(GUARD).unwrap().unwrap()
    }

    fn checks(&self) -> Vec<String> {
        findings(&self.state, 0)
            .iter()
            .map(|finding| {
                assert_eq!(finding["severity"], "info");
                finding["check"].as_str().unwrap().to_owned()
            })
            .collect()
    }

    fn notice(&self) -> Option<prefrontal_core_store::user_notice::UserNotice> {
        self.store
            .get_user_notice_by_key("system", "system", "module-stopped:key-guard")
            .unwrap()
            .filter(|notice| notice.resolved_at.is_none())
    }
}

fn guard(hooks: Value) -> Value {
    json!({"module_id":GUARD,"state":"running","configured_enabled":true,"nonce_verified":true,
        "capabilities":{"provides":["step-transform-provider/v2"]},"hooks":hooks})
}

fn adds() -> Value {
    json!([{"hook":"pre_user","ops":["append"]}])
}

fn masks() -> Value {
    json!([{"hook":"pre_user","ops":["append","replace"]}])
}

fn hooks(answer: &Option<HookAnswer>) -> Option<Value> {
    answer
        .as_ref()
        .map(|answer| serde_json::from_str(&answer.hooks).unwrap())
}

fn text(hooks: Value) -> Value {
    HookList::read(&hooks).unwrap().to_value()
}

#[tokio::test]
async fn one_card_for_a_stranger_and_none_for_our_own() {
    let computer = Computer::new("module-permissions-first");
    let mut own = guard(masks());
    own["module_id"] = json!("magic-context");
    let modules = vec![guard(masks()), own];
    for _ in 0..3 {
        computer.pass(modules.clone()).await;
    }
    assert_eq!(computer.approvals.filings().len(), 1);
    let filing = &computer.approvals.filings()[0];
    assert_eq!(
        filing["title"],
        "Allow \"key-guard\" in your chats on example-mac?"
    );
    assert_eq!(filing["require_presence"], true);
    assert!(filing.get("expires_in_ms").is_none());
    assert_eq!(
        filing["no_answer"],
        "Until you answer, key-guard isn't used in any chat."
    );
    assert!(filing["facts"]
        .as_array()
        .unwrap()
        .contains(&json!({"label":"Program","value":"/Applications/key-guard"})));
    assert_eq!(computer.row().card.unwrap().card_id, "el_1");
    assert_eq!(computer.checks(), ["module_hooks_card_open"]);
}

#[tokio::test]
async fn a_card_that_was_filed_but_not_saved_is_found_again() {
    let mut computer = Computer::new("module-permissions-crash");
    computer.pass(vec![guard(masks())]).await;
    assert!(computer
        .store
        .close_module_hook_card(GUARD, "el_1")
        .unwrap());
    computer.restart();
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.approvals.open().len(), 1);
    assert_eq!(computer.row().card.unwrap().card_id, "el_1");
}

#[tokio::test]
async fn a_yes_counts_once_and_only_with_the_check() {
    let mut computer = Computer::new("module-permissions-yes");
    computer.pass(vec![guard(masks())]).await;
    computer.approvals.answer(card::ALLOW, false);
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.row().allowed, None, "nobody checked who it was");
    assert_eq!(computer.approvals.open().len(), 1, "it asks again");

    computer.approvals.answer(card::ALLOW, true);
    computer.restart();
    assert!(computer.pass(vec![guard(masks())]).await, "plans change");
    let row = computer.row();
    assert_eq!(hooks(&row.allowed), Some(text(masks())));
    assert_eq!(row.allowed.as_ref().unwrap().at_ms, 11_000);
    assert_eq!(row.card, None);
    assert!(!computer.pass(vec![guard(masks())]).await);
    assert_eq!(computer.row(), row);
    assert!(computer.approvals.open().is_empty());
    assert!(computer.checks().is_empty());
}

#[tokio::test]
async fn a_card_in_an_unknown_state_does_not_hold_up_the_others() {
    let mut computer = Computer::new("module-permissions-unknown-state");
    let mut other = guard(masks());
    other["module_id"] = json!("zebra-guard");
    let modules = vec![guard(masks()), other];
    computer.pass(modules.clone()).await;
    let answer = |state: &str, index: usize| {
        let mut cards = computer.approvals.cards.lock().unwrap();
        cards[index]["state"] = json!(state);
        cards[index]["answered_choice_id"] = json!(card::ALLOW);
        cards[index]["answered_at_ms"] = json!(11_000);
        cards[index]["presence"] = json!("verified");
    };
    answer("postponed", 0);
    answer("answered", 1);
    let asked = || {
        let calls = computer.approvals.calls.lock().unwrap();
        let about = calls.iter().filter(|call| {
            call["method"] == "consent.get" && call["params"]["elicitation_id"] == "el_1"
        });
        about.count()
    };
    computer.pass(modules.clone()).await;
    computer.pass(modules.clone()).await;
    let other = computer.store.module_hook_permission("zebra-guard");
    assert!(other.unwrap().unwrap().allowed.is_some());
    assert_eq!(computer.row().allowed, None);
    assert_eq!(asked(), 1, "it's asked about once in a start");

    answer("answered", 0);
    computer.restart();
    computer.pass(modules).await;
    assert!(computer.row().allowed.is_some());
}

#[tokio::test]
async fn the_answer_to_a_card_ends_the_wait_for_it() {
    let computer = Computer::new("module-permissions-answer");
    computer.pass(vec![guard(adds())]).await;
    let cards = open_cards(&computer.store, &BTreeSet::new());
    assert_eq!(cards.len(), 1);
    let wait = next_answer(Some(&computer.client), &cards);
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    computer.approvals.answer(card::ALLOW, true);
    let card = wait.await;
    assert_eq!(card, cards[0]);
    // A pass that couldn't use the answer doesn't make the loop spin.
    assert!(open_cards(&computer.store, &BTreeSet::from([card])).is_empty());
    assert!(computer.pass(vec![guard(adds())]).await);

    let nothing = next_answer(Some(&computer.client), &[]);
    assert!(futures_util::poll!(std::pin::pin!(nothing)).is_pending());
}

#[tokio::test]
async fn an_allowed_module_that_comes_back_is_named_once() {
    let computer = Computer::new("module-permissions-returned");
    let process = |spawn: u64, state: &str| {
        let mut entry = guard(masks());
        entry["spawn"] = json!(spawn);
        entry["state"] = json!(state);
        vec![entry]
    };
    let none = Changed::default();
    let returned = Changed {
        policy: false,
        returned: [GUARD.to_owned()].into(),
    };
    // Nobody allowed it yet.
    computer.pass(process(1, "running")).await;
    assert_eq!(computer.changes(process(2, "running")).await, none);

    computer.approvals.answer(card::ALLOW, true);
    assert_eq!(
        computer.changes(process(2, "running")).await,
        Changed {
            policy: true,
            returned: BTreeSet::new(),
        }
    );
    assert_eq!(computer.changes(process(2, "running")).await, none);
    // The list may show the restart, or only the next process.
    assert_eq!(computer.changes(process(2, "restarting")).await, none);
    assert_eq!(computer.changes(process(3, "running")).await, returned);
    assert_eq!(computer.changes(process(3, "running")).await, none);
    assert_eq!(computer.changes(process(4, "running")).await, returned);
    // It runs, but doesn't take requests yet.
    let mut warming = process(5, "running");
    warming[0]["ready"] = json!(false);
    assert_eq!(computer.changes(warming).await, none);
    assert_eq!(computer.changes(process(5, "running")).await, returned);
}

#[tokio::test]
async fn a_module_whose_list_can_be_read_again_comes_back() {
    let computer = Computer::new("module-permissions-readable-again");
    let process = |spawn: u64, hooks: Value, ready: bool| {
        let mut entry = guard(hooks);
        entry["spawn"] = json!(spawn);
        entry["ready"] = json!(ready);
        vec![entry]
    };
    let unreadable = || json!({"malformed":"ops is missing"});
    let changed = |policy: bool, returned: bool| Changed {
        policy,
        returned: returned.then(|| GUARD.to_owned()).into_iter().collect(),
    };
    computer.pass(process(1, masks(), true)).await;
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(process(1, masks(), true)).await;

    let broken = computer.changes(process(2, unreadable(), true)).await;
    assert_eq!(broken, changed(true, false));
    let again = computer.changes(process(3, unreadable(), true)).await;
    assert_eq!(again, changed(false, false), "still nothing to compose");
    // The fixed version runs a moment before it takes requests. A plan that is
    // composed in that moment lacks it, so its Fonso has to hear of it again.
    let warming = computer.changes(process(4, masks(), false)).await;
    assert_eq!(warming, changed(true, false));
    let ready = computer.changes(process(4, masks(), true)).await;
    assert_eq!(ready, changed(false, true));
}

#[tokio::test]
async fn an_answer_to_a_card_that_was_replaced_is_not_used() {
    let computer = Computer::new("module-permissions-replaced");
    computer.pass(vec![guard(adds())]).await;
    // The new version runs before the person answers.
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.approvals.open().len(), 1);
    assert_eq!(computer.row().card.unwrap().card_id, "el_2");
    // They saw the first card and said yes to it at the same moment.
    computer.approvals.cards.lock().unwrap()[0]["state"] = json!("pending");
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.row().allowed, None);
}

#[tokio::test]
async fn a_version_that_wants_more_keeps_the_old_yes_until_the_answer() {
    let computer = Computer::new("module-permissions-more");
    computer.pass(vec![guard(adds())]).await;
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(vec![guard(adds())]).await;
    computer.pass(vec![guard(masks())]).await;
    let filing = computer.approvals.filings().pop().unwrap();
    assert_eq!(
        filing["title"],
        "Allow \"key-guard\" to do more in your chats on example-mac?"
    );
    assert!(filing["prompt"]
        .as_str()
        .unwrap()
        .starts_with("New: Can read your messages and change them before the model sees them\n"));
    assert_eq!(hooks(&computer.row().allowed), Some(text(adds())));

    // The old version is back, so the question is gone.
    computer.pass(vec![guard(adds())]).await;
    assert!(computer.approvals.open().is_empty());
    assert_eq!(computer.row().card, None);

    computer.pass(vec![guard(masks())]).await;
    computer.approvals.answer(card::DENY, false);
    computer.pass(vec![guard(masks())]).await;
    let row = computer.row();
    assert_eq!(hooks(&row.allowed), Some(text(adds())));
    assert_eq!(hooks(&row.declined), Some(text(masks())));
    assert!(computer.approvals.open().is_empty());
}

#[tokio::test]
async fn a_no_is_remembered_for_its_list_also_after_a_restart() {
    let mut computer = Computer::new("module-permissions-no");
    computer.pass(vec![guard(adds())]).await;
    computer.approvals.answer(card::DENY, false);
    computer.pass(vec![guard(adds())]).await;
    computer.restart();
    computer.pass(vec![guard(adds())]).await;
    assert!(computer.approvals.open().is_empty());
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.approvals.open().len(), 1);
}

#[tokio::test]
async fn a_list_that_cannot_be_read_asks_nothing_and_keeps_the_yes() {
    let computer = Computer::new("module-permissions-malformed");
    computer.pass(vec![guard(adds())]).await;
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(vec![guard(adds())]).await;
    let allowed = computer.row().allowed;
    computer
        .pass(vec![guard(json!({"malformed":"ops is missing"}))])
        .await;
    assert!(computer.approvals.open().is_empty());
    assert_eq!(computer.row().allowed, allowed);
    let findings = findings(&computer.state, 0);
    assert_eq!(findings.len(), 1);
    assert!(findings[0]["summary"]
        .as_str()
        .unwrap()
        .contains("ops is missing"));

    let mut silent = guard(adds());
    silent.as_object_mut().unwrap().remove("hooks");
    computer.pass(vec![silent]).await;
    assert_eq!(
        super::findings(&computer.state, 0)[0]["summary"],
        "The module key-guard changes chats but doesn't say how in its manifest. It needs a version that does."
    );
}

#[tokio::test]
async fn a_missing_or_old_approvals_is_a_line_and_nothing_more() {
    let computer = Computer::new("module-permissions-old");
    for declares in [vec![], vec!["consent/v1", CAP_CONSENT_NO_EXPIRY_V1]] {
        *computer.approvals.declares.lock().unwrap() = declares;
        computer.pass(vec![guard(adds())]).await;
        assert!(computer.approvals.filings().is_empty());
        assert_eq!(computer.checks(), ["module_hooks_not_asked"]);
    }
}

#[tokio::test]
async fn a_program_that_the_service_did_not_start_gets_no_card() {
    let computer = Computer::new("module-permissions-by-hand");
    let mut by_hand = guard(adds());
    by_hand["nonce_verified"] = json!(false);
    computer.pass(vec![by_hand]).await;
    assert!(computer.approvals.filings().is_empty());
}

#[tokio::test]
async fn a_removed_yes_brings_no_card_until_its_no_is_removed_too() {
    let computer = Computer::new("module-permissions-revoke");
    computer.pass(vec![guard(adds())]).await;
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(vec![guard(adds())]).await;
    // A new version asks for more, and its card is open.
    computer.pass(vec![guard(masks())]).await;

    let rows =
        |params: Value| list(&computer.store, &computer.state, &params).unwrap()["grants"].clone();
    let grants = rows(json!({}));
    assert_eq!(
        grants,
        json!([{
            "id": "module-hooks:allow:key-guard",
            "holder": {"kind":"installed_module","module_id":GUARD,"label":GUARD},
            "module": "prefrontal", "subject_label": "Your chats", "scope": "module_hooks",
            "scope_label": "Can read your messages and add text to them.",
            "granted_at_ms": 11_000, "source": "person", "card_ref": "el_1",
            "removal_note": "From now on, your Fonsos see your messages and tool results without its changes.",
            "words": {
                "subject_label": {"code": "your_chats"},
                "scope_label": {"join": "sentences", "of": [{"code": "hook_message_add"}]},
                "removal_note": {"code": "hook_removed_changes"},
            },
        }])
    );
    assert_eq!(rows(json!({"agent_id":"agent-a"})), json!([]));

    let revoke = |id: &Value| revoke(&computer.store, &computer.state, &json!({"id":id})).unwrap();
    assert_eq!(revoke(&grants[0]["id"]), json!({"outcome":"revoked"}));
    assert_eq!(revoke(&grants[0]["id"]), json!({"outcome":"not_found"}));
    assert_eq!(revoke(&json!("grt_1")), json!({"outcome":"not_found"}));
    assert!(computer.pass(vec![guard(masks())]).await, "plans change");
    assert!(computer.approvals.open().is_empty(), "the open card goes");
    // Neither the list that was allowed nor the new one is asked about.
    computer.pass(vec![guard(adds())]).await;
    assert!(computer.approvals.open().is_empty());

    let denied = rows(json!({}));
    assert_eq!(denied[0]["effect"], "deny");
    assert_eq!(
        denied[0]["scope_label"],
        "key-guard isn’t allowed to work in your chats."
    );
    assert_ne!(denied[0]["id"], grants[0]["id"]);
    assert!(denied[0].get("removal_note").is_none());
    assert_eq!(revoke(&denied[0]["id"]), json!({"outcome":"revoked"}));
    computer.pass(vec![guard(adds())]).await;
    assert_eq!(computer.approvals.open().len(), 1);
}

#[tokio::test]
async fn the_person_hears_once_that_chats_go_on_without_a_module() {
    let computer = Computer::new("module-permissions-stopped");
    let in_state = |state: &str| {
        let mut entry = guard(masks());
        entry["state"] = json!(state);
        entry
    };
    computer.pass(vec![guard(masks())]).await;
    computer.pass(vec![]).await;
    assert_eq!(computer.notice(), None, "it was in no chat");
    computer.pass(vec![guard(masks())]).await;
    computer.approvals.answer(card::ALLOW, true);
    computer.pass(vec![guard(masks())]).await;
    for state in ["restarting", "failed"] {
        computer.pass(vec![in_state(state)]).await;
        assert_eq!(computer.notice(), None, "chats wait: {state}");
    }

    computer.pass(vec![in_state("disabled")]).await;
    let notice = computer.notice().unwrap();
    assert_eq!(notice.delivered_severity, "attention");
    assert_eq!(notice.title, "key-guard was turned off on this computer.");
    assert_eq!(
        notice.body.as_deref(),
        Some("Your chats go on without it. What it would have checked or changed now goes to the model as it is.")
    );
    computer.pass(vec![in_state("disabled")]).await;
    assert_eq!(computer.notice().unwrap().update_count, notice.update_count);
    computer.pass(vec![guard(masks())]).await;
    assert_eq!(computer.notice(), None);
    computer.pass(vec![]).await;
    assert_eq!(
        computer.notice().unwrap().title,
        "key-guard was removed from this computer."
    );
}

/// A Fonso whose persona requires the module keeps its checks, and what they
/// can't check is refused. Its person must not read that the protection is gone.
#[test]
fn the_notice_names_the_fonsos_that_dont_go_on_without_the_module() {
    use prefrontal_core_store::user_notice::own::{ChatModuleGoneNeeded, Names, OwnNotice};
    for (names, expected) in [
        (&["Ada"][..], "Ada needs it, and can’t use the tools that it checks until it’s back."),
        (&["Ada", "Nora"][..], "These Fonsos need it, and can’t use the tools that it checks until it’s back: Ada and Nora."),
        (&["Ada", "Nora", "Olga"][..], "These Fonsos need it, and can’t use the tools that it checks until it’s back: Ada, Nora and Olga."),
        (
            &["Ada", "Nora", "Olga", "Sami", "Tilda"][..],
            "These Fonsos need it, and can’t use the tools that it checks until it’s back: Ada, Nora, Olga and 2 more.",
        ),
    ] {
        let notice = ChatModuleGoneNeeded {
            module: Thing::new("key-guard", "key-guard"),
            how: ModuleGoneHow::Stopped,
            fonsos: Some(Names::new(names.iter().take(3), names.len())),
        }
        .content();
        assert_eq!(notice.body.unwrap(), format!("{expected} Your other chats go on without it."));
    }
}

#[test]
fn only_approvals_reads_and_removes_permissions() {
    let runtime = crate::manager_runtime::tests::runtime();
    let approvals = Principal::Reserved {
        module_id: "cingulate".into(),
    };
    let other = Principal::Reserved {
        module_id: "basal".into(),
    };
    for method in [LIST, REVOKE] {
        for caller in [None, Some(&Principal::Direct), Some(&other)] {
            let refusal = runtime
                .dispatch_permissions(caller, method, &json!({"id":"x"}))
                .unwrap_err();
            assert_eq!(refusal.code, "permissions_operator_required");
        }
        runtime
            .dispatch_permissions(Some(&approvals), method, &json!({"id":"x"}))
            .unwrap();
    }
}
