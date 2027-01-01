use std::collections::{BTreeMap, BTreeSet};

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::fetch_plan::head_tool_groups::{
    extends_builtin, ASK, ATHENA, BOARD, HEAD_PROGRAM_TOOLS, HIRE, INBOX, KNOWHOW, NOTIFY, PEERS,
    REVIEW, ROOMS, SAY, SIDEKICK, WORK,
};
use prefrontal_base::persona::private::{self, AuthoredLayer};
pub(super) use prefrontal_core_store::local_persona::message_tools;
use prefrontal_core_store::local_persona::{
    local_name, LocalPersona, LocalPersonaOrigin, LocalPersonaRow, MessageToolSnapshot,
    SavePersona, SavedLayer,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{check_private_slot, checked_package, invalid, only_fields, string};

pub(super) enum Input {
    Create {
        name: String,
        layer: AuthoredLayer,
    },
    Fork {
        name: String,
        slug: String,
        title: Option<String>,
        from: FromLayer,
        /// The person's own version of the copied content. Without it the fork
        /// is an exact copy.
        changes: Option<AuthoredLayer>,
    },
    Edit {
        digest: String,
        layer: AuthoredLayer,
    },
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum FromLayer {
    Catalog { name: String, version: String },
    Private { digest: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Requires {
    packages: BTreeMap<String, String>,
}

pub(super) fn parse_intent(params: &Value) -> Result<Input, ErrorBody> {
    if params.get("digest").is_some() {
        only_fields(
            params,
            &[
                "request_key",
                "digest",
                "title",
                "summary",
                "prompt",
                "body",
                "requires",
            ],
        )?;
        return Ok(Input::Edit {
            digest: string(params, "digest")?.into(),
            layer: whole_layer(params, String::new())?,
        });
    }
    let slug = string(params, "slug")?;
    let name = local_name(slug).ok_or_else(|| invalid("slug"))?;
    if let Some(from) = params.get("from") {
        // A fork with changes sends the whole content, as an edit does, so that
        // a field the app left out can't silently keep the original's value.
        let changed = ["summary", "prompt", "body", "requires"]
            .iter()
            .any(|field| params.get(field).is_some());
        only_fields(
            params,
            &[
                "request_key",
                "from",
                "slug",
                "title",
                "summary",
                "prompt",
                "body",
                "requires",
            ],
        )?;
        let from = serde_json::from_value(from.clone()).map_err(|_| invalid("from"))?;
        let title = params
            .get("title")
            .map(|_| text(params, "title"))
            .transpose()?;
        Ok(Input::Fork {
            name,
            slug: slug.into(),
            title,
            from,
            changes: changed
                .then(|| whole_layer(params, slug.into()))
                .transpose()?,
        })
    } else {
        only_fields(
            params,
            &[
                "request_key",
                "slug",
                "title",
                "summary",
                "prompt",
                "extends",
                "capabilities",
                "skills",
                "flows",
                "options",
            ],
        )?;
        let mut body = json!({"prompt":"prompt.md"});
        for field in ["capabilities", "skills", "flows", "options"] {
            body[field] = params
                .get(field)
                .filter(|v| v.is_array())
                .ok_or_else(|| invalid(field))?
                .clone();
        }
        if let Some(extends) = params.get("extends") {
            body["extends"] = extends.clone();
        }
        Ok(Input::Create {
            name,
            layer: AuthoredLayer {
                slug: slug.into(),
                title: string(params, "title")?.into(),
                summary: string(params, "summary")?.into(),
                prompt: text(params, "prompt")?,
                body,
                requires: None,
            },
        })
    }
}

/// All of a persona's content, as an edit and a fork with changes send it.
fn whole_layer(params: &Value, slug: String) -> Result<AuthoredLayer, ErrorBody> {
    let body = params
        .get("body")
        .filter(|body| body.is_object())
        .ok_or_else(|| invalid("body"))?;
    Ok(AuthoredLayer {
        slug,
        title: text(params, "title")?,
        summary: text(params, "summary")?,
        prompt: text(params, "prompt")?,
        body: body.clone(),
        requires: Some(parse_pins(&params["requires"])?),
    })
}

pub(super) fn parse_pins(value: &Value) -> Result<BTreeMap<String, String>, ErrorBody> {
    let requires: Requires =
        serde_json::from_value(value.clone()).map_err(|_| invalid("requires"))?;
    Ok(requires.packages)
}

pub(super) fn text(params: &Value, field: &str) -> Result<String, ErrorBody> {
    params[field]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid(field))
}

impl Input {
    pub(super) fn intent(&self) -> SavePersona<'_> {
        match self {
            Self::Create { name, .. } => SavePersona::New {
                name,
                from_digest: None,
            },
            Self::Fork { name, from, .. } => SavePersona::New {
                name,
                from_digest: match from {
                    FromLayer::Private { digest } => Some(digest),
                    FromLayer::Catalog { .. } => None,
                },
            },
            Self::Edit { digest, .. } => SavePersona::Edit { digest },
        }
    }

    pub(super) fn save(
        &self,
        source: Option<&LocalPersonaRow>,
        installed: &InstalledPackages,
        cache: &BlobCache,
    ) -> Result<Option<SavedLayer>, ErrorBody> {
        // An edit that keeps a composed persona as it was, although its base has
        // an update.
        let mut keeps_composed = false;
        let (layer, forked_from, message_tool_snapshot) = match self {
            Self::Create { layer, .. } => {
                check_message_tools(&layer.body, &MessageToolSnapshot::new())?;
                (layer.clone(), None, None)
            }
            Self::Edit { digest, layer } => {
                let source = source.ok_or_else(|| super::missing(digest))?;
                let package = checked_package(source)?;
                check_message_tools(&layer.body, &source.message_tool_snapshot)?;
                if same_layer(layer, &package) {
                    // Without a change of the text, a save still takes the update
                    // of a base that waits for the person.
                    if private::base_updates(&package, installed)?.is_empty() {
                        return Ok(None);
                    }
                    keeps_composed = private::resolved_dependencies(&package)?.is_none();
                }
                let mut layer = layer.clone();
                layer.slug = own_slug(&package)?;
                (layer, None, None)
            }
            Self::Fork { .. } => self.forked(source, installed, cache)?,
        };
        let saved = match compile(&layer, installed, cache) {
            // The editor can't save every persona that was composed in a hire. The
            // persona list asks for no edit of such a persona, so saving it as it
            // is stays without effect instead of failing.
            Err(_) if keeps_composed => return Ok(None),
            saved => saved?,
        };
        // An app can send the versions of an older read. Compiling replaces them
        // with the installed ones, and only then is it clear that nothing changed.
        if matches!(self, Self::Edit { .. })
            && source.is_some_and(|source| source.bytes.digest == saved.bytes.digest)
        {
            return Ok(None);
        }
        Ok(Some(SavedLayer {
            forked_from,
            message_tool_snapshot,
            ..saved
        }))
    }

    /// The content a fork saves, with its origin and frozen message tool
    /// options. `source` is the stored row of a private original.
    pub(super) fn forked(
        &self,
        source: Option<&LocalPersonaRow>,
        installed: &InstalledPackages,
        cache: &BlobCache,
    ) -> Result<Forked, ErrorBody> {
        let Self::Fork {
            slug,
            title,
            from,
            changes,
            ..
        } = self
        else {
            return Err(invalid("from"));
        };
        let (copied, origin, snapshot) = match from {
            FromLayer::Catalog { name, version } => {
                let copied = catalog_layer(name, version, installed, cache)?;
                let snapshot = message_tools(&copied.body);
                let origin = LocalPersonaOrigin {
                    name: name.clone(),
                    version: version.clone(),
                };
                (copied, Some(origin), snapshot)
            }
            FromLayer::Private { digest } => {
                let source = source.ok_or_else(|| super::missing(digest))?;
                let package = checked_package(source)?;
                // The changes may drop what the original can't find here any more.
                if changes.is_none() {
                    private::verify_dependencies(&package, installed)?;
                }
                let copied = stored_layer(package)?;
                (copied, None, source.message_tool_snapshot.clone())
            }
        };
        let layer = match changes {
            Some(changes) => {
                check_message_tools(&changes.body, &snapshot)?;
                changes.clone()
            }
            None => AuthoredLayer {
                slug: slug.clone(),
                title: title.clone().unwrap_or(copied.title),
                ..copied
            },
        };
        Ok((layer, origin, Some(snapshot)))
    }

    /// The Catalog persona that this input copies.
    pub(super) fn source_package(&self) -> Option<&str> {
        match self {
            Self::Fork {
                from: FromLayer::Catalog { name, .. },
                ..
            } => Some(name),
            _ => None,
        }
    }

    /// The private version this input starts from.
    pub(super) fn source_digest(&self) -> Option<&str> {
        match self {
            Self::Fork {
                from: FromLayer::Private { digest },
                ..
            }
            | Self::Edit { digest, .. } => Some(digest),
            _ => None,
        }
    }
}

type Forked = (
    AuthoredLayer,
    Option<LocalPersonaOrigin>,
    Option<MessageToolSnapshot>,
);

/// Compile `layer` with the packages installed now.
pub(super) fn compile(
    layer: &AuthoredLayer,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<SavedLayer, ErrorBody> {
    let bytes = private::compile(layer, installed, cache)?;
    let package = bytes.checked_package().ok_or_else(|| invalid("body"))?;
    Ok(SavedLayer {
        slot_eligible: check_private_slot(&package, installed).is_ok(),
        bytes,
        forked_from: None,
        message_tool_snapshot: None,
    })
}

/// The content a person wrote in a stored version.
pub(super) fn stored_layer(package: LocalPersona) -> Result<AuthoredLayer, ErrorBody> {
    Ok(AuthoredLayer {
        slug: own_slug(&package)?,
        requires: Some(direct_pins(&package)?),
        title: package.title,
        summary: package.summary,
        prompt: package.prompt,
        body: package.body,
    })
}

fn own_slug(package: &LocalPersona) -> Result<String, ErrorBody> {
    package
        .name
        .strip_prefix("local:persona-")
        .map(str::to_owned)
        .ok_or_else(|| invalid("slug"))
}

/// An installed catalog persona's own content, exactly as a fork copies it.
pub(super) fn catalog_layer(
    name: &str,
    version: &str,
    installed: &InstalledPackages,
    cache: &BlobCache,
) -> Result<AuthoredLayer, ErrorBody> {
    let mut catalog = private::read_catalog_layer(name, version, installed, cache)?;
    if catalog.legacy_persona_base {
        append_legacy_tags(&mut catalog.body)?;
    }
    Ok(AuthoredLayer {
        slug: String::new(),
        title: catalog.title,
        summary: catalog.summary,
        prompt: catalog.prompt,
        body: catalog.body,
        requires: Some(catalog.requires),
    })
}

fn append_legacy_tags(body: &mut Value) -> Result<(), ErrorBody> {
    // The tools that a persona-base older than FIRST_DECLARING_BASE gives without naming
    // them. A copy must not grant groups that were introduced later.
    const LEGACY_BASE_GROUPS: &[&str] = &[
        WORK,
        BOARD,
        ASK,
        ROOMS,
        PEERS,
        ATHENA,
        HIRE,
        INBOX,
        KNOWHOW,
        REVIEW,
        SIDEKICK,
        NOTIFY,
        HEAD_PROGRAM_TOOLS,
        SAY,
    ];
    let has_option =
        options(body).any(|option| values(option).any(|value| value.get("message_tool").is_some()));
    let entries = body["capabilities"]
        .as_array_mut()
        .ok_or_else(|| invalid("body.capabilities"))?;
    entries.extend(
        LEGACY_BASE_GROUPS
            .iter()
            .filter(|&&tag| has_option || tag != SAY)
            .map(|tag| json!({"capability":tag, "need":"mandatory"})),
    );
    Ok(())
}

pub(super) fn direct_pins(package: &LocalPersona) -> Result<BTreeMap<String, String>, ErrorBody> {
    serde_json::from_value(package.closure["requires"].clone()).map_err(|_| invalid("requires"))
}

pub(super) fn same_layer(layer: &AuthoredLayer, package: &LocalPersona) -> bool {
    layer.title == package.title
        && layer.summary == package.summary
        && layer.prompt == package.prompt
        && layer.body == package.body
        && (extends_builtin(package.body["extends"].as_str())
            || layer
                .requires
                .as_ref()
                .is_some_and(|pins| direct_pins(package).is_ok_and(|stored| *pins == stored)))
}

fn options(body: &Value) -> impl Iterator<Item = &Value> {
    body["options"].as_array().into_iter().flatten()
}

fn values(option: &Value) -> impl Iterator<Item = &Value> {
    option["values"].as_array().into_iter().flatten()
}

pub(super) fn check_message_tools(
    body: &Value,
    snapshot: &MessageToolSnapshot,
) -> Result<(), ErrorBody> {
    let refused = || {
        ErrorBody::new(
            "persona_message_tool_option",
            "A private persona can't change the message tool option.",
        )
    };
    let mut matched = BTreeSet::new();
    for option in options(body) {
        let id = option["id"].as_str();
        if let Some((id, frozen)) = id.and_then(|id| snapshot.get(id).map(|row| (id, row))) {
            let mut ids = BTreeSet::new();
            for value in values(option) {
                let id = value["id"].as_str().ok_or_else(refused)?;
                let expected = frozen.get(id).ok_or_else(refused)?;
                let actual = value
                    .get("message_tool")
                    .map(|v| v.as_str().ok_or_else(refused))
                    .transpose()?;
                if !ids.insert(id) || actual != expected.as_deref() {
                    return Err(refused());
                }
            }
            if !matched.insert(id) || ids.len() != frozen.len() {
                return Err(refused());
            }
        } else if values(option).any(|value| value.get("message_tool").is_some()) {
            return Err(refused());
        }
    }
    if matched.len() != snapshot.len() {
        return Err(refused());
    }
    Ok(())
}
