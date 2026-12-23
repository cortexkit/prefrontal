//! The person's answer to a Fonso's request for more access posts one notice,
//! and leaves the on and off notices as they are.

use cortexkit_role_agent_inbox::read::ItemState;

use super::*;
use crate::plugin_access::request_notices::FAMILY as ANSWER_FAMILY;

const ADDED: &str = "access_added";
const DECLINED: &str = "access_declined";

fn answer(agent: &str, cause: &str, request: &str) -> Value {
    json!({"agent_id": agent, "package": PACKAGE, "state": "granted", "cause": cause,
           "grant_instance": FIRST, "title": "Cloudflare", "request_id": request,
           "permissions": ["workers:write", "zone:read"]})
}

/// Send `body` through the real event reader. The settlement counts the on and
/// off notices, not the answers.
async fn send(runtime: &Arc<ManagerRuntime>, body: &Value, id: &str, count: u64) -> Settlement {
    let agent = body["agent_id"].as_str().unwrap();
    let publication = publication(agent, PACKAGE, body);
    replay(runtime, &publication, id, 1, count, false).await
}

/// Each answer pending for `agent`, in insert order, as JSON.
fn answers(runtime: &ManagerRuntime, agent: &str) -> Vec<Value> {
    runtime
        .store
        .inbox_pending_items(&InboxTarget::Head(agent.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == ANSWER_FAMILY)
        .map(|item| serde_json::to_value(&item.notice).unwrap())
        .collect()
}

#[tokio::test]
async fn an_added_access_wakes_and_a_declined_one_waits_with_the_agreed_texts() {
    for (cause, wanted, named, unnamed) in [
        (
            ADDED,
            Attention::Wake,
            "Cloudflare now has the access you asked for: `workers:write`, `zone:read`. Repeat the refused call if you still need it.",
            "@cortexkit/plugin-notion now has the access you asked for. Repeat the refused call if you still need it.",
        ),
        (
            DECLINED,
            Attention::Ride,
            "The person decided not to add this access to Cloudflare: `workers:write`, `zone:read`. Go on without it, and say so if your task can't be done without it.",
            "The person decided not to add the access you asked for to @cortexkit/plugin-notion. Go on without it, and say so if your task can't be done without it.",
        ),
    ] {
        let (runtime, agent) = runtime(true);
        let runtime = Arc::new(runtime);
        let _grant = grant(&agent, Some(FIRST));
        let generation = crate::plugin_access::generation(&agent);
        let mut body = answer(&agent, cause, "request-1");
        body["permissions"] = json!(["workers:write", "a `quoted` name", "zone:read"]);
        assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Ack(0));
        assert!(crate::plugin_access::generation(&agent) > generation);

        let mut body = answer(&agent, cause, "request-2");
        body["permissions"] = json!(["not`usable"]);
        body.as_object_mut().unwrap().remove("title");
        assert_eq!(send(&runtime, &body, "m2", 1).await, Settlement::Ack(0));

        let posted = answers(&runtime, &agent);
        assert_eq!(
            posted.iter().map(text).collect::<Vec<_>>(),
            [named, unnamed]
        );
        for notice in &posted {
            assert_eq!(notice["attention"], attention(wanted));
        }
    }
}

/// Service Connections' own recorded events, checked against their sums.
#[tokio::test]
async fn the_recorded_answers_post_one_notice_each() {
    use sha2::{Digest, Sha256};
    const SUMS: &str = include_str!("../../../../../test-vectors/plugin-more-access-v1/SHA256SUMS");
    const ADDED_EVENT: &[u8] =
        include_bytes!("../../../../../test-vectors/plugin-more-access-v1/event-access-added.json");
    const DECLINED_EVENT: &[u8] = include_bytes!(
        "../../../../../test-vectors/plugin-more-access-v1/event-access-declined.json"
    );
    const HIDDEN_TOOL_EVENT: &[u8] = include_bytes!(
        "../../../../../test-vectors/plugin-more-access-v1/event-hidden-tool-added.json"
    );
    for (name, bytes, wanted, expected) in [
        (
            "event-access-added.json",
            ADDED_EVENT,
            Attention::Wake,
            "Cloudflare now has the access you asked for: `zones:read`. Repeat the refused call if you still need it.",
        ),
        (
            "event-access-declined.json",
            DECLINED_EVENT,
            Attention::Ride,
            "The person decided not to add this access to Cloudflare: `workers:write`. Go on without it, and say so if your task can't be done without it.",
        ),
        // The words of the service's own page, where it doesn't name a permission.
        (
            "event-hidden-tool-added.json",
            HIDDEN_TOOL_EVENT,
            Attention::Wake,
            "Sentry now has the access you asked for: `Triage Issues`. Repeat the refused call if you still need it.",
        ),
    ] {
        let sum = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(SUMS.lines().any(|line| line == sum), "{name} changed");
        let event: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(event["event"], "plugin_access_changed");
        assert_eq!(event["version"], 1);
        let agent = event["headers"]["agent"].as_str().unwrap();
        let package = event["headers"]["package"].as_str().unwrap();
        let publication = publication(agent, package, &event["body"]);

        let runtime = crate::manager_runtime::tests::runtime();
        runtime
            .store
            .seed_board_boot_agent_for_tests(agent, "ses_recorded_answer", AgentRole::Head)
            .unwrap();
        bind_head(&runtime, agent, "ses_recorded_answer");
        let request = json!({"method": "plugin_access.get",
                             "params": {"agent_id": agent, "package": package}});
        let _get = use_plugin_fixture(move |asked| {
            assert_eq!(asked, &request);
            Ok(json!({"result": {"state": "granted", "grant_instance": SECOND}}))
        });
        for count in [1, 2] {
            assert_eq!(
                replay(&runtime, &publication, "recorded", 1, count, false).await,
                Settlement::Ack(0),
                "{name}"
            );
        }
        let posted = answers(&runtime, agent);
        assert_eq!(posted.len(), 1, "{name}: {posted:?}");
        assert_eq!(text(&posted[0]), expected);
        assert_eq!(posted[0]["attention"], attention(wanted));
    }
}

#[tokio::test]
async fn an_answer_without_a_request_id_is_refused() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    let _fixture =
        use_plugin_fixture(|request| panic!("a refused event must not read Plexus: {request}"));
    for cause in [ADDED, DECLINED] {
        let mut body = answer(&agent, cause, "request-1");
        body.as_object_mut().unwrap().remove("request_id");
        assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Term);
    }
    assert!(answers(&runtime, &agent).is_empty());
}

#[tokio::test]
async fn a_replayed_answer_posts_nothing_more_even_after_a_restart() {
    let scratch = prefrontal_test_support::ScratchDir::new("plugin-access-answer-reopen");
    let (first, agent) = configure_runtime(reopened_runtime(scratch.path()), true);
    let first = Arc::new(first);
    let bodies = [
        answer(&agent, ADDED, "request-added"),
        answer(&agent, DECLINED, "request-declined"),
    ];
    {
        let _grant = grant(&agent, Some(FIRST));
        for body in &bodies {
            assert_eq!(send(&first, body, "m1", 1).await, Settlement::Ack(0));
        }
    }
    let posted = answers(&first, &agent);
    assert_eq!(posted.len(), 2, "{posted:?}");
    let _fixture =
        use_plugin_fixture(|request| panic!("a repeated answer must not read Plexus: {request}"));
    for (body, id) in bodies.iter().zip(["m1", "m2"]) {
        assert_eq!(send(&first, body, id, 2).await, Settlement::Ack(0));
    }
    assert_eq!(answers(&first, &agent), posted);
    drop(first);

    let second = Arc::new(reopened_runtime(scratch.path()));
    for body in &bodies {
        // A repeat may name the plugin or the permissions differently.
        let mut renamed = body.clone();
        renamed["title"] = json!("Another title");
        for body in [body, &renamed] {
            assert_eq!(send(&second, body, "m1", 3).await, Settlement::Ack(0));
        }
    }
    assert_eq!(answers(&second, &agent), posted);
}

#[tokio::test]
async fn an_undelivered_decline_gives_way_when_the_access_is_added_after_all() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    let _grant = grant(&agent, Some(FIRST));
    // Another request keeps its own notice.
    for (cause, request) in [
        (DECLINED, "request-other"),
        (DECLINED, "request-1"),
        (ADDED, "request-1"),
        (DECLINED, "request-1"),
    ] {
        let body = answer(&agent, cause, request);
        assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Ack(0));
    }
    let posted = answers(&runtime, &agent);
    assert_eq!(posted.len(), 2, "{posted:?}");
    assert!(text(&posted[0]).starts_with("The person decided not to"));
    assert!(text(&posted[1]).starts_with("Cloudflare now has the access"));
    assert_eq!(posted[1]["attention"], attention(Attention::Wake));
    let replaced = runtime
        .store
        .inbox_core_item_by_source(ANSWER_FAMILY, "request_id", "request-1")
        .unwrap()
        .unwrap();
    assert_eq!(replaced.state, ItemState::Pending);
    assert_eq!(replaced.source["cause"], ADDED);
}

#[tokio::test]
async fn a_decline_that_arrives_after_the_added_access_is_dropped() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    let _grant = grant(&agent, Some(FIRST));
    for cause in [ADDED, DECLINED] {
        let body = answer(&agent, cause, "request-1");
        assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Ack(0));
    }
    let posted = answers(&runtime, &agent);
    assert_eq!(posted.len(), 1, "{posted:?}");
    assert!(text(&posted[0]).starts_with("Cloudflare now has the access"));
}

#[tokio::test]
async fn an_answer_needs_the_plugin_on_but_not_the_same_grant() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    for cause in [ADDED, DECLINED] {
        let body = answer(&agent, cause, cause);
        let before = answers(&runtime, &agent).len();
        {
            let _off = grant(&agent, None);
            assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Ack(0));
        }
        assert_eq!(answers(&runtime, &agent).len(), before, "{cause}");
        // The event names the first grant; the plugin was turned on again since.
        let _on = grant(&agent, Some(SECOND));
        assert_eq!(send(&runtime, &body, "m2", 1).await, Settlement::Ack(0));
        assert_eq!(answers(&runtime, &agent).len(), before + 1, "{cause}");
    }
}

#[tokio::test]
async fn an_agent_that_is_not_a_live_head_gets_no_answer() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=2 WHERE agent_id=?1",
            [&agent],
        )
        .unwrap();
    assert!(!runtime.store.inbox_is_live_head(&agent).unwrap());
    let _fixture = use_plugin_fixture(|request| panic!("no head can read this answer: {request}"));
    for cause in [ADDED, DECLINED] {
        let body = answer(&agent, cause, "request-1");
        assert_eq!(send(&runtime, &body, "m1", 1).await, Settlement::Ack(0));
    }
    assert!(answers(&runtime, &agent).is_empty());
}

#[tokio::test]
async fn a_failed_access_read_retries_the_answer() {
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    let body = answer(&agent, ADDED, "request-1");
    {
        let _fixture = use_plugin_fixture(|_| Err("fixture get unavailable".into()));
        assert_eq!(
            send(&runtime, &body, "m1", 1).await,
            Settlement::Nak(RETRY_DELAY)
        );
    }
    assert!(answers(&runtime, &agent).is_empty());
    let _grant = grant(&agent, Some(FIRST));
    assert_eq!(send(&runtime, &body, "m1", 2).await, Settlement::Ack(0));
    assert_eq!(answers(&runtime, &agent).len(), 1);
}

/// Turn a plugin on, off and on again, with repeats, and return the text and
/// attention of each on and off notice. With `answered`, answers to requests
/// arrive before and after every change.
async fn on_and_off_notices(answered: bool) -> Vec<(String, Value)> {
    use PluginAccessState::{Granted, None};
    let (runtime, agent) = runtime(true);
    let runtime = Arc::new(runtime);
    let mut sent = 0;
    for (step, (state, instance)) in [
        (Granted, FIRST),
        (Granted, FIRST),
        (None, FIRST),
        (None, FIRST),
        (Granted, SECOND),
        (None, FIRST),
    ]
    .into_iter()
    .enumerate()
    {
        // The last step is a late repeat of the first withdrawal, while the
        // second grant is on.
        let current = match (step, state) {
            (5, _) => Some(SECOND),
            (_, Granted) => Some(instance),
            (_, None) => std::option::Option::None,
        };
        for before in [true, false] {
            if answered {
                let _on = grant(&agent, Some(instance));
                for cause in [ADDED, DECLINED] {
                    let body = answer(&agent, cause, &format!("{step}-{before}-{cause}"));
                    send(&runtime, &body, "answer", 1).await;
                    sent += 1;
                }
            }
            if before {
                let _access = grant(&agent, current);
                deliver(
                    &runtime,
                    change(&agent, true, state, instance, step as u64 + 1),
                    1,
                    false,
                )
                .await;
            }
        }
    }
    assert_eq!(answers(&runtime, &agent).len(), sent);
    notices(&runtime, &agent)
        .into_iter()
        .map(|notice| (text(&notice).to_owned(), notice["attention"].clone()))
        .collect()
}

#[tokio::test]
async fn on_and_off_notices_are_the_same_with_answers_between_them() {
    let without = on_and_off_notices(false).await;
    assert_eq!(without.len(), 3, "{without:?}");
    assert_eq!(on_and_off_notices(true).await, without);
}

#[tokio::test]
async fn an_answer_leaves_a_grant_that_waits_for_its_tools_waiting() {
    let (mut runtime, agent) = runtime(true);
    let _grant = grant(&agent, Some(FIRST));
    set_catalog(&mut runtime, Catalog::NoTools);
    let waiting = Arc::new(runtime.clone());
    let granted = change(&agent, true, PluginAccessState::Granted, FIRST, 1);
    assert_eq!(
        deliver(&waiting, granted, 1, false).await,
        Settlement::Ack(0)
    );
    let deferred = || {
        waiting
            .store
            .deferred_plugin_notice(&agent, PACKAGE)
            .unwrap()
    };
    let before = deferred();
    assert!(before.is_some());
    let body = answer(&agent, ADDED, "request-1");
    assert_eq!(send(&waiting, &body, "m1", 1).await, Settlement::Ack(0));
    assert_eq!(answers(&waiting, &agent).len(), 1);
    assert_eq!(deferred(), before);

    set_catalog(&mut runtime, Catalog::WithGuide);
    let ready = Arc::new(runtime);
    assert_eq!(
        deliver(&ready, tools_changed(&agent, FIRST, 2), 1, false).await,
        Settlement::Ack(1)
    );
}
