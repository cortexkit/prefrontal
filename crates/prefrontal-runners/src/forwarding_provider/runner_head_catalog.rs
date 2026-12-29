use super::{BTreeSet, CatalogTool, ErrorBody, ForwardingTool, ServedTool, ServedTools, Value};
use crate::runner_head_tools;

enum Candidate<'a> {
    Forwarded(&'a ServedTool),
    Owned(&'static str),
    #[cfg(test)]
    Test(&'a CatalogTool),
}

impl Candidate<'_> {
    fn name(&self) -> &str {
        match self {
            Self::Forwarded(tool) => tool.tool.name(),
            Self::Owned(name) => name,
            #[cfg(test)]
            Self::Test(tool) => &tool.name,
        }
    }
}

fn select<'a>(
    served: &'a ServedTools,
    forwarding: impl IntoIterator<Item = Candidate<'a>>,
    message_tool: Option<&str>,
    message_tools_by_tag: bool,
    omitted: &[Value],
    meetings: bool,
) -> Vec<Candidate<'a>> {
    let mut candidates: Vec<_> = forwarding.into_iter().collect();
    candidates.extend(
        runner_head_tools::TOOLS
            .iter()
            .copied()
            .map(Candidate::Owned),
    );
    if served.allows_runner_head_remote_tools() {
        candidates.push(Candidate::Owned(runner_head_tools::MACHINES));
    }
    #[cfg(test)]
    if let Some(tool) = &served.test_runner_head_tool {
        if !candidates
            .iter()
            .any(|candidate| candidate.name() == tool.name)
        {
            candidates.push(Candidate::Test(tool));
        }
    }
    let unselected_message_tool = if message_tool == Some("say") {
        "notify"
    } else {
        "say"
    };
    candidates.retain(|candidate| {
        let name = candidate.name();
        let grant = crate::fetch_plan::head_tool_groups::grant_tool(name);
        (message_tools_by_tag || candidate.name() != unselected_message_tool)
            && !omitted
                .iter()
                .any(|omitted| *omitted == name || *omitted == grant)
            && (meetings || !runner_head_tools::MEETING_TOOLS.contains(&candidate.name()))
    });
    let admitted = crate::persona::tool_surface::tool_surface(
        candidates
            .iter()
            .map(|candidate| candidate.name().to_owned())
            .collect(),
    );
    candidates.retain(|candidate| admitted.iter().any(|name| name == candidate.name()));
    candidates
}

fn forwarding(served: &ServedTools) -> impl Iterator<Item = &ServedTool> {
    served
        .tools()
        .iter()
        .filter(|tool| tool.tool.in_preset(super::PRESET_HEAD))
}

pub(super) fn render_tools(
    served: &ServedTools,
    excluded: &BTreeSet<ForwardingTool>,
    message_tool: Option<&str>,
    message_tools_by_tag: bool,
    omitted: &[Value],
    meetings: bool,
) -> Result<Vec<CatalogTool>, ErrorBody> {
    let candidates = select(
        served,
        forwarding(served)
            .filter(|tool| !excluded.contains(&tool.tool))
            .map(Candidate::Forwarded),
        message_tool,
        message_tools_by_tag,
        omitted,
        meetings,
    );
    if message_tool == Some("say") && !candidates.iter().any(|candidate| candidate.name() == "say")
    {
        return Err(ErrorBody::new("head_message_tool_unavailable", "This head's persona talks through say, but prefrontal serves no say tool to it, so its plan wasn't changed. Set the agent's persona back, or check that say is served."));
    }
    Ok(candidates
        .into_iter()
        .map(|candidate| match candidate {
            Candidate::Forwarded(tool) => tool.catalog_tool(),
            Candidate::Owned(name) => runner_head_tools::catalog_tool(name)
                .expect("runner-head candidate has a catalog entry"),
            #[cfg(test)]
            Candidate::Test(tool) => tool.clone(),
        })
        .collect())
}

#[cfg(test)]
mod message_tag_tests {
    use super::*;
    use crate::fetch_plan::head_tool_groups::{Selection, ASK, NOTIFY, SAY};
    use crate::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};
    use serde_json::json;

    #[test]
    fn message_tags_have_four_direct_catalog_shapes() {
        for (tags, expected) in [
            (&[][..], &["ask"][..]),
            (&[NOTIFY][..], &["ask", "notify"][..]),
            (&[SAY][..], &["ask", "say"][..]),
            (&[SAY, NOTIFY][..], &["ask", "notify", "say"][..]),
        ] {
            let declarations: Vec<_> = tags
                .iter()
                .copied()
                .chain([ASK])
                .map(|capability| PersonaCapability {
                    capability: capability.into(),
                    need: PersonaNeed::Mandatory,
                    default_delivery: CapabilityDelivery::Direct,
                })
                .collect();
            let selection = Selection::from_choices(&declarations, &[], false, false).unwrap();
            let mut spec = crate::fetch_plan::plan::PlanSpec::default();
            runner_head_tools::use_runner_head_tools_with_selection(
                &mut spec,
                &ServedTools::from_catalog_modules(&[]),
                false,
                None,
                true,
                None,
                &selection.omitted_tools(false).collect::<Vec<_>>(),
                selection.meetings(),
            )
            .unwrap();
            let core = &spec.tool_items[0];
            assert_eq!(
                core.item.params[runner_head_tools::MESSAGE_TOOLS_BY_TAG_PARAM],
                json!(true)
            );
            assert!(!core
                .item
                .params
                .contains_key(runner_head_tools::MESSAGE_TOOL_PARAM));
            assert_eq!(
                core.tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}
