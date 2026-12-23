//! The `attribution.read` query: pages the append-only attribution log the
//! Spending Tracker prices from. Job facts are served only to readers that ask
//! for them with `job_facts`.

use super::*;
use subc_protocol::Principal;

impl ManagerRuntime {
    pub fn is_attribution_tracker(principal: Option<&Principal>) -> bool {
        matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "astrocyte")
    }

    pub fn attribution_read(
        &self,
        params: Value,
        principal: Option<&Principal>,
    ) -> Result<Value, ManagerOpError> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            after: Option<String>,
            limit: Option<i64>,
            #[serde(default)]
            job_facts: bool,
        }
        let params: Params = serde_json::from_value(params).map_err(|_| ManagerOpError {
            code: "invalid_params",
            message: "attribution.read takes only `after` (a fact sequence as a decimal string, such as \"0\"), `limit` (1 to 1000) and `job_facts` (true to include job facts)".into(),
        })?;
        let original_after = params.after.clone();
        let after = match params.after {
            None => 0,
            Some(after) if !after.is_empty() && after.bytes().all(|byte| byte.is_ascii_digit()) => {
                after.parse::<i64>().map_err(|_| ManagerOpError {
                    code: "invalid_params",
                    message: "`after` is larger than any fact sequence".into(),
                })?
            }
            Some(_) => {
                return Err(ManagerOpError {
                    code: "invalid_params",
                    message: "`after` must be a fact sequence as a decimal string, such as \"0\""
                        .into(),
                })
            }
        };
        if Self::is_attribution_tracker(principal) && original_after.is_some() {
            self.store
                .acknowledge_attribution_cursor(after)
                .map_err(|_| ManagerOpError {
                    code: "store_error",
                    message: "prefrontal couldn't read the attribution log; retry".into(),
                })?;
        }
        let mut page = self
            .store
            .attribution_read_with_job_facts(
                after,
                params.limit.unwrap_or(500).clamp(1, 1000) as usize,
                params.job_facts,
            )
            .map_err(|_| ManagerOpError {
                code: "store_error",
                message: "prefrontal couldn't read the attribution log; retry".into(),
            })?;
        if page.next.parse::<i64>() == Ok(after) {
            page.next = original_after.unwrap_or_else(|| "0".into());
        }
        serde_json::to_value(page).map_err(|_| ManagerOpError {
            code: "store_error",
            message: "prefrontal couldn't encode the attribution page; retry".into(),
        })
    }
}
