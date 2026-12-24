//! Read a pool-wide quota block before retrying an automatic inbox delivery.
//! Only Routing knows all the accounts that could serve a provider and model.

use std::{future::Future, num::NonZeroU64, path::Path, time::Duration};

use cortexkit_role_routing::{
    describe::{check_describe, RoleDescribe},
    ops::{ROLE_DESCRIBE, ROUTE_POOL_BLOCK},
    pool_block::{read_pool_block_reply, PoolBlockRequest},
};
use serde_json::json;
use subc_client_rs::CallOptions;
use subc_protocol::BindIdentity;

use crate::catalog_follower::{shared_daemon_catalog_consumer, CatalogSlot};

#[derive(Debug, PartialEq, Eq)]
pub enum PoolCheck {
    Blocked {
        retry_after_secs: Option<NonZeroU64>,
    },
    /// An ordinary attempt is still subject to all admission checks.
    NoProof,
    /// Discovery, transport or decoding failed. Leave the existing wait in place.
    Unavailable,
}

const TIMEOUT: Duration = Duration::from_secs(3);

pub async fn check(
    connection_file: &Path,
    catalog_consumer: &CatalogSlot,
    provider: &str,
    model: &str,
) -> PoolCheck {
    let read = async {
        let Ok(consumer) = shared_daemon_catalog_consumer(connection_file, catalog_consumer).await
        else {
            return PoolCheck::Unavailable;
        };
        // Routing accepts this read from the module itself. Do not attach
        // a session or flow scope or send an account list.
        read_with(provider, model, |body| {
            crate::routing_target::call(
                &consumer,
                BindIdentity::new(prefrontal_core::MODULE_ID, "inbox-pool-check"),
                None,
                body,
                CallOptions {
                    timeout: TIMEOUT,
                    ..CallOptions::default()
                },
            )
        })
        .await
    };
    tokio::time::timeout(TIMEOUT, read)
        .await
        .unwrap_or(PoolCheck::Unavailable)
}

async fn read_with<F, E>(
    provider: &str,
    model: &str,
    mut call: impl FnMut(Vec<u8>) -> F,
) -> PoolCheck
where
    F: Future<Output = Result<Vec<u8>, E>>,
{
    if provider.trim().is_empty() || model.trim().is_empty() {
        return PoolCheck::Unavailable;
    }
    let describe = json!({"method": ROLE_DESCRIBE, "params": {}});
    let Ok(bytes) = call(describe.to_string().into_bytes()).await else {
        return PoolCheck::Unavailable;
    };
    let Ok(surface) = cortexkit_role_routing::wire::read_reply::<RoleDescribe>(&bytes) else {
        return PoolCheck::Unavailable;
    };
    if check_describe(&surface).is_err() || !surface.serves_pool_block() {
        return PoolCheck::Unavailable;
    }
    let query =
        json!({"method": ROUTE_POOL_BLOCK, "params": PoolBlockRequest::new(provider, model)});
    let Ok(reply) = call(query.to_string().into_bytes()).await else {
        return PoolCheck::Unavailable;
    };
    // Validate the original bytes: duplicate fields must not turn a malformed
    // reply into an apparent all-clear.
    match read_pool_block_reply(&reply) {
        Ok(answer) if answer.is_blocked() => PoolCheck::Blocked {
            retry_after_secs: answer.retry_after_secs(),
        },
        Ok(_) => PoolCheck::NoProof,
        Err(_) => PoolCheck::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;

    fn description(with_pool: bool) -> Vec<u8> {
        use cortexkit_role_routing::{capabilities, describe::ConsumerEntry};
        let mut description = RoleDescribe::new(vec![ConsumerEntry::new("athena", false)], true);
        for &group in capabilities::KNOWN {
            if with_pool || group != capabilities::POOL_BLOCK {
                description = description.with_capability(group);
            }
        }
        for &(op, _) in capabilities::OP_GROUPS {
            if with_pool || op != ROUTE_POOL_BLOCK {
                description.ops.push(op.to_owned());
            }
        }
        check_describe(&description).unwrap();
        cortexkit_role_routing::wire::reply_body(&description).unwrap()
    }

    async fn replay(response: Result<&[u8], ()>) -> PoolCheck {
        let mut calls = Vec::new();
        let result = read_with("example", "model-a", |bytes| {
            calls.push(serde_json::from_slice::<serde_json::Value>(&bytes).unwrap());
            ready(if calls.len() == 1 {
                Ok(description(true))
            } else {
                response.map(Vec::from)
            })
        })
        .await;
        assert_eq!(
            calls,
            [
                json!({"method":"role.describe","params":{}}),
                json!({"method":"route.pool_block","params":{"provider":"example","model":"model-a"}}),
            ]
        );
        result
    }

    #[tokio::test]
    async fn recorded_pool_block_seven_logins_and_leave_one_out() {
        let expected = include_bytes!("../../../test-vectors/pool-block-v1/request.json");
        for (reply, result) in [
            (
                include_bytes!("../../../test-vectors/pool-block-v1/blocked.json").as_slice(),
                PoolCheck::Blocked {
                    retry_after_secs: NonZeroU64::new(900),
                },
            ),
            (
                include_bytes!("../../../test-vectors/pool-block-v1/no-proof.json").as_slice(),
                PoolCheck::NoProof,
            ),
        ] {
            let mut calls = 0;
            let actual = read_with("synthetic", "model", |body| {
                calls += 1;
                if calls == 1 {
                    return ready(Ok::<_, ()>(description(true)));
                }
                assert_eq!(body.as_slice(), expected);
                ready(Ok(reply.to_vec()))
            })
            .await;
            assert_eq!(calls, 2);
            assert_eq!(actual, result);
        }
    }

    #[tokio::test]
    async fn pool_block_is_not_an_account_selection() {
        assert_eq!(
            replay(Ok(br#"{"result":{"blocked":true,"retry_after_secs":900}}"#)).await,
            PoolCheck::Blocked {
                retry_after_secs: NonZeroU64::new(900)
            }
        );
        assert_eq!(
            replay(Ok(br#"{"result":{"blocked":true}}"#)).await,
            PoolCheck::Blocked {
                retry_after_secs: None
            }
        );
        assert_eq!(
            replay(Ok(br#"{"result":{"blocked":false}}"#)).await,
            PoolCheck::NoProof
        );
    }

    #[tokio::test]
    async fn discovery_failure_never_asks_an_older_router() {
        for answer in [Ok(description(false)), Ok(b"{}".to_vec()), Err(())] {
            let mut first = Some(answer);
            assert_eq!(
                read_with("example", "model-a", |_| ready(first.take().unwrap())).await,
                PoolCheck::Unavailable
            );
            assert!(first.is_none());
        }
    }

    #[tokio::test]
    async fn lost_or_invalid_proof_is_not_a_negative_answer() {
        assert_eq!(replay(Err(())).await, PoolCheck::Unavailable);
        for body in [
            br#"{"result":{"blocked":true,"blocked":false}}"#.as_slice(),
            br#"{"result":{"blocked":true},"result":{"blocked":false}}"#,
            br#"{"result":{"blocked":false,"retry_after_secs":1}}"#,
            br#"{"result":{"blocked":true,"retry_after_secs":0}}"#,
            br#"{"result":{"blocked":true,"retry_after_secs":null}}"#,
            br#"{"result":{"blocked":false,"account":"example"}}"#,
            br#"{"result":{"blocked":null}}"#,
            br#"{"result":[false]}"#,
            br#"{"result":{"blocked":false}"#,
        ] {
            assert_eq!(replay(Ok(body)).await, PoolCheck::Unavailable, "{body:?}");
        }
    }
}
