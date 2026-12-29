use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::private;
use prefrontal_core_store::local_persona::{
    digest, AuthoringRefusal, LocalPersona, LocalPersonaRow, PrivatePersonaUsers, RequestReceipt,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::manager_runtime::ManagerRuntime;
use crate::runner_head_runtime::switch_refusal;

mod for_agent;
mod layer;
mod preview;
mod publish;
mod renewal;
mod slots;
pub(crate) use renewal::{RenewalPass, RENEWAL_RETRY};
pub(crate) use slots::check_private_slot;

pub const SAVE: &str = "persona.save";
pub use prefrontal_core_store::local_persona::SAVE_FOR_AGENT;
pub const DELETE: &str = "persona.delete";
pub const REQUEST_STATUS: &str = "persona.request_status";
pub const READ: &str = "persona.read";
pub const LIST: &str = "persona.list";
pub const PREVIEW: &str = "persona.preview";
pub const PUBLISH_PREPARE: &str = "persona.publish_prepare";

impl ManagerRuntime {
    pub fn dispatch_persona_authoring(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        let installed = self.installed_packages();
        let cache = BlobCache::for_database(&self.core_ctx.sqlite_path);
        if method == PREVIEW {
            return preview::preview(self, &installed, &cache, params);
        }
        if method == PUBLISH_PREPARE {
            return publish::prepare(&self.store, self.data_dir(), &installed, &params);
        }
        dispatch(&self.store, &installed, &cache, method, params)
    }

    pub fn reconcile_persona_releases_on_boot(&self) -> Result<(), ErrorBody> {
        publish::reconcile_on_boot(&self.store)
    }

    #[cfg(feature = "fault-seams")]
    pub fn hold_persona_release_for_test(&self, params: &Value) -> Result<impl Drop, ErrorBody> {
        publish::hold_for_test(
            &self.store,
            self.data_dir(),
            &self.installed_packages(),
            params,
        )
    }
}

pub fn dispatch(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    cache: &BlobCache,
    method: &str,
    params: Value,
) -> Result<Value, ErrorBody> {
    match method {
        SAVE | DELETE => {
            let key = string(&params, "request_key")?;
            let params_digest = request_digest(&params);
            let result = if method == SAVE {
                let intent = layer::parse_intent(&params);
                store.save_private_persona(
                    key,
                    &params_digest,
                    intent
                        .as_ref()
                        .map(layer::Input::intent)
                        .map_err(Clone::clone),
                    |source| {
                        intent
                            .as_ref()
                            .map_err(Clone::clone)?
                            .save(source, installed, cache)
                    },
                )
            } else {
                let target = only_fields(&params, &["request_key", "digest"])
                    .and_then(|_| string(&params, "digest"));
                store.delete_private_persona(key, &params_digest, target)
            };
            result.map_err(store_error)?.map_err(authoring_error)
        }
        REQUEST_STATUS => {
            only_fields(&params, &["operation", "params"])?;
            let operation = string(&params, "operation")?;
            if !matches!(operation, SAVE | SAVE_FOR_AGENT | DELETE) {
                return Err(invalid("operation"));
            }
            let write_params = &params["params"];
            if !write_params.is_object() {
                return Err(invalid("params"));
            }
            let key = string(write_params, "request_key")?;
            let receipt = store
                .private_persona_request_status(operation, key, &request_digest(write_params))
                .map_err(store_error)?;
            match receipt {
                RequestReceipt::Recorded(reply) => Ok(json!({"state":"done", "reply":reply})),
                RequestReceipt::NotRecorded => Ok(json!({"state":"not_recorded"})),
                RequestReceipt::Conflict => {
                    Err(authoring_error(AuthoringRefusal::RequestKeyConflict))
                }
            }
        }
        READ if params.get("name").is_some() => {
            only_fields(&params, &["name", "version"])?;
            let name = string(&params, "name")?;
            let version = string(&params, "version")?;
            let layer = layer::catalog_layer(name, version, installed, cache)?;
            Ok(json!({
                "name":name, "version":version, "extends":layer.body["extends"],
                "title":layer.title, "summary":layer.summary, "prompt":layer.prompt,
                "message_tool_snapshot":layer::message_tools(&layer.body),
                "body":layer.body, "requires":{"packages":layer.requires},
            }))
        }
        READ => {
            only_fields(&params, &["digest"])?;
            let digest = string(&params, "digest")?;
            let (row, users) = store
                .private_persona_with_users(digest)
                .map_err(store_error)?
                .ok_or_else(|| missing(digest))?;
            let package = checked_package(&row)?;
            let mut answer = metadata(&row, &package);
            answer["used_by"] = json!(users);
            answer["title"] = json!(package.title);
            answer["summary"] = json!(package.summary);
            answer["prompt"] = json!(package.prompt);
            answer["body"] = package.body;
            answer["requires"] = json!({"packages": package.closure["requires"]});
            answer["edited_from"] = json!(row.edited_from);
            answer["message_tool_snapshot"] = json!(row.message_tool_snapshot);
            Ok(answer)
        }
        LIST => {
            if !params.is_null() {
                only_fields(&params, &[])?;
            }
            let personas = store
                .private_personas_with_users()
                .map_err(store_error)?
                .iter()
                .map(|(row, users)| list_row(row, users, installed, cache))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(json!({"personas": personas}))
        }
        _ => Err(ErrorBody::new(
            "unknown_method",
            "This persona operation doesn't exist.",
        )),
    }
}

fn request_digest(params: &Value) -> String {
    let mut canonical = params.clone();
    canonical.sort_all_objects();
    digest(canonical.to_string().as_bytes())
}

fn list_row(
    row: &LocalPersonaRow,
    users: &PrivatePersonaUsers,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<Value, ErrorBody> {
    let package = checked_package(row)?;
    let mut value = metadata(row, &package);
    if let Some(update) = renewal::waiting_update(row, users, &package, installed, cache) {
        value["update"] = update;
    }
    value["used_by"] = json!(users);
    value["id"] = json!(row.name);
    value["title"] = json!(package.title);
    value["description"] = json!(package
        .summary
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" "));
    value["source"] = json!({"kind":"local", "digest":row.bytes.digest});
    value["selector"] = json!({"package":row.name, "version":row.bytes.digest});
    value["slot"] = json!(format!("{}@{}", row.name, row.bytes.digest));
    value["selectable"] = json!(private::verify_dependencies(&package, installed).is_ok());
    Ok(value)
}

fn metadata(row: &LocalPersonaRow, package: &LocalPersona) -> Value {
    let mut value = json!({"name":row.name, "digest":row.bytes.digest, "lineage":row.lineage,
        "version":row.version, "latest":row.latest, "forked_from":row.forked_from,
        "extends":package.body["extends"], "created_at_ms":row.created_at_ms,
        "updated_at_ms":row.updated_at_ms});
    if row.renewed {
        value["renewed"] = json!(true);
    }
    value
}

pub(crate) fn checked_package(row: &LocalPersonaRow) -> Result<LocalPersona, ErrorBody> {
    row.bytes
        .checked_package()
        .filter(|package| package.name == row.name && !package.extends_retired_head())
        .ok_or_else(|| missing(&row.bytes.digest))
}

fn only_fields(params: &Value, fields: &[&str]) -> Result<(), ErrorBody> {
    for key in params.as_object().ok_or_else(|| invalid("params"))?.keys() {
        if !fields.contains(&key.as_str()) {
            return Err(invalid(key));
        }
    }
    Ok(())
}

fn string<'a>(params: &'a Value, field: &str) -> Result<&'a str, ErrorBody> {
    params[field]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| invalid(field))
}

fn refusal(code: &str, message: &str, detail: Value) -> ErrorBody {
    let mut error = ErrorBody::new(code, message);
    error.detail = Some(detail);
    error
}

fn invalid(field: &str) -> ErrorBody {
    refusal(
        "invalid_params",
        "A persona field is invalid; `field` names it.",
        json!({"field":field}),
    )
}

fn missing(digest: &str) -> ErrorBody {
    refusal(
        "private_persona_missing",
        "That version of the private persona isn't on this computer.",
        json!({"digest":digest}),
    )
}

fn store_error(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::error!(?error, "private persona authoring transaction failed");
    ErrorBody::new(
        "store_error",
        "This computer's persona store couldn't finish the request. Try again.",
    )
}

fn authoring_error(error: AuthoringRefusal<ErrorBody>) -> ErrorBody {
    use AuthoringRefusal::*;
    match error {
        Input(error) => error,
        Missing(digest) => missing(&digest),
        RequestKeyConflict => ErrorBody::new(
            "request_key_conflict",
            "This request key was already used with different details. Send a new key.",
        ),
        NameTaken(name) => refusal(
            "persona_name_taken",
            "A private persona with this name already exists on this computer. Choose another name.",
            json!({"name":name}),
        ),
        Stale {
            digest,
            latest_digest,
            latest_version,
        } => refusal(
            "persona_edit_stale",
            "This version was already edited; edit `latest_version` instead.",
            json!({"digest":digest, "latest_digest":latest_digest, "latest_version":latest_version}),
        ),
        VersionExists { digest, version } => refusal(
            "persona_version_exists",
            "This version of the private persona already exists.",
            json!({"digest":digest, "version":version}),
        ),
        InMove(agents) => refusal(
            "persona_in_move",
            "Some Fonsos using this persona are moving between computers (`agents`). Try again after the move.",
            json!({"agents":agents}),
        ),
        SlotIneligible(slots) => refusal(
            "persona_slot_ineligible",
            "Quick-session slots use this persona, and the edited version no longer fits them (`slots`).",
            json!({"slots":slots}),
        ),
        InUse { agents, slots } => refusal(
            "persona_in_use",
            "Fonsos or quick-session slots still use this version (`agents`, `slots`). Move them to another persona first.",
            json!({"agents":agents, "slots":slots}),
        ),
        Agent(error) => switch_refusal(error),
    }
}
