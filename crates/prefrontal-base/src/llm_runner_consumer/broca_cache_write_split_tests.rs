use super::*;
use crate::broca_cache_write_split_samples::Sample;
#[cfg(test)]
use crate::broca_cache_write_split_samples::PAIRS;

struct CapturedAnswer(&'static [u8]);

impl RawCallTransport for CapturedAnswer {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        _: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move { Ok(Sample::reply(self.0)) })
    }
}

pub fn consumer(body: &'static [u8]) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedAnswer(body)))
}

#[cfg(test)]
#[tokio::test]
async fn cache_write_split_consumer_status_reader_preserves_usage() {
    for pair in PAIRS {
        let mut usages = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let status = consumer(sample.status)
                .status_snapshot(Path::new("/synthetic"), "sample", Some("cache-run"))
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", pair.name));
            assert_eq!(
                broca_usage_from_value(status.usage.as_ref()),
                Some(pair.expected_usage()),
                "{}",
                pair.name
            );
            usages.push(status.usage);
        }
        pair.assert_raw_usage(usages[0].as_ref(), usages[1].as_ref());
    }
}

#[cfg(test)]
#[tokio::test]
async fn cache_write_split_prompt_status_reader_preserves_usage() {
    for pair in PAIRS {
        let mut usages = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let status = consumer(sample.status)
                .prompt_status_snapshot(Path::new("/synthetic"), "sample")
                .await
                .unwrap();
            assert_eq!(
                broca_usage_from_value(status.usage.as_ref()),
                Some(pair.expected_usage())
            );
            usages.push(status.usage);
        }
        pair.assert_raw_usage(usages[0].as_ref(), usages[1].as_ref());
    }
}

#[cfg(test)]
#[tokio::test]
async fn cache_write_split_consumer_result_reader_preserves_usage() {
    for pair in PAIRS {
        let mut usages = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let result = consumer(sample.result)
                .run_result(Path::new("/synthetic"), "sample", "cache-run")
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", pair.name));
            assert_eq!(
                broca_usage_from_value(result.usage.as_ref()),
                Some(pair.expected_usage()),
                "{}",
                pair.name
            );
            usages.push(result.usage);
        }
        pair.assert_raw_usage(usages[0].as_ref(), usages[1].as_ref());
    }
}

#[cfg(test)]
#[test]
fn cache_write_split_shared_usage_parser_preserves_run_and_model_totals() {
    for pair in PAIRS {
        for (surface, before, after) in pair.bodies() {
            let before = Sample::body(before);
            let after = Sample::body(after);
            pair.assert_raw_usage(before.get("usage"), after.get("usage"));
            for (old, new) in std::iter::once((&before["usage"], &after["usage"])).chain(
                before["usage"]["by_model"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .zip(after["usage"]["by_model"].as_array().unwrap()),
            ) {
                let old = broca_usage_from_value(Some(old)).expect("before usage is measured");
                let new = broca_usage_from_value(Some(new)).expect("after usage is measured");
                assert_eq!(new, old, "{} {surface}", pair.name);
                assert_eq!(new, pair.expected_usage(), "{} {surface}", pair.name);
            }
        }
    }
}

#[cfg(test)]
#[test]
fn cache_write_split_runner_usage_types_read_the_split_and_keep_the_total() {
    use cortexkit_role_llm_runner::usage::{ModelUsage, RunUsage};

    // Since llm-runner 0.8.49 the usage types read the 5m/1h split. Apart from
    // the split, an after body decodes exactly as its before body did.
    fn without_split(mut usage: RunUsage) -> RunUsage {
        usage.cache_write_5m_tokens = None;
        usage.cache_write_1h_tokens = None;
        for model in &mut usage.by_model {
            model.cache_write_5m_tokens = None;
            model.cache_write_1h_tokens = None;
        }
        usage
    }
    fn split_sums(total: Option<u64>, five: Option<u64>, hour: Option<u64>) -> bool {
        match (five, hour) {
            (None, None) => true,
            (five, hour) => total == Some(five.unwrap_or(0) + hour.unwrap_or(0)),
        }
    }

    for pair in PAIRS {
        for (surface, before, after) in pair.bodies() {
            let decode = |bytes| {
                let raw = Sample::body(bytes);
                let usage: RunUsage = serde_json::from_value(raw["usage"].clone())
                    .unwrap_or_else(|error| panic!("{} {surface}: {error}", pair.name));
                assert!(usage.consistent(), "{} {surface}", pair.name);
                for (model, raw_model) in usage
                    .by_model
                    .iter()
                    .zip(raw["usage"]["by_model"].as_array().unwrap())
                {
                    let decoded: ModelUsage = serde_json::from_value(raw_model.clone()).unwrap();
                    assert_eq!(&decoded, model);
                    assert_eq!(
                        decoded.cache_write_tokens,
                        Some(pair.expected_usage().cache_write_tokens)
                    );
                    assert!(
                        split_sums(
                            decoded.cache_write_tokens,
                            decoded.cache_write_5m_tokens,
                            decoded.cache_write_1h_tokens
                        ),
                        "{} {surface}",
                        pair.name
                    );
                }
                assert!(
                    split_sums(
                        usage.cache_write_tokens,
                        usage.cache_write_5m_tokens,
                        usage.cache_write_1h_tokens
                    ),
                    "{} {surface}",
                    pair.name
                );
                usage
            };
            let before_usage = decode(before);
            let after_usage = decode(after);
            assert_eq!(
                before_usage,
                without_split(after_usage.clone()),
                "{} {surface}",
                pair.name
            );
            assert_eq!(after_usage.by_model.len(), 1);
            assert_eq!(
                after_usage.input_tokens,
                Some(pair.expected_usage().input_tokens)
            );
            assert_eq!(
                after_usage.output_tokens,
                Some(pair.expected_usage().output_tokens)
            );
            assert_eq!(
                after_usage.cache_write_tokens,
                Some(pair.expected_usage().cache_write_tokens)
            );
            let typed_usage = if surface == "run.status" {
                let status: cortexkit_role_llm_runner::run::RunStatus =
                    parse_envelope(surface, &Sample::reply(after)).unwrap();
                status.usage
            } else {
                let result: cortexkit_role_llm_runner::run::RunResult =
                    parse_envelope(surface, &Sample::reply(after)).unwrap();
                result.usage
            };
            assert_eq!(typed_usage, Some(after_usage), "{} {surface}", pair.name);
        }
    }
}
