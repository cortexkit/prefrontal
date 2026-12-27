use std::collections::BTreeMap;

use serde_json::{json, Map};
use subc_protocol::manifest::{
    ManagementOperation, ModuleManifestBuilder, OperationGroup, OperationPayload,
};
use subc_protocol::provider_declarations::ProviderDeclarations;

use super::{rows, Confirm, Op, OperationDelivery, Row};

pub(crate) fn published() -> impl Iterator<Item = &'static Row> {
    rows().filter(|row| row.published)
}

pub(crate) fn served_operations() -> Vec<ManagementOperation> {
    let _ = Op::by_name();
    published()
        .map(|row| ManagementOperation {
            name: row.name.to_owned(),
            kind: (*row.kind).clone(),
            description: row.description.map(str::to_owned),
        })
        .collect()
}

pub(crate) fn phone_declarations() -> ProviderDeclarations {
    let pairs = ordered(published().filter_map(|row| {
        let (position, audience) = row.paired.declaration()?;
        Some((
            position,
            json!({"surface": "management", "name": row.name, "audience": audience}),
        ))
    }));
    let callosum = Map::from_iter([
        ("version".into(), json!(1)),
        ("phone_operations".into(), json!(pairs)),
    ]);
    ProviderDeclarations::from([("callosum".into(), callosum)])
}

pub(crate) fn operation_delivery() -> BTreeMap<String, OperationDelivery> {
    published()
        .filter_map(|row| Some((row.name.to_owned(), row.delivery.cloned()?)))
        .collect()
}

pub(crate) fn operation_payloads() -> BTreeMap<String, OperationPayload> {
    published()
        .filter_map(|row| {
            let bytes =
                usize::try_from(row.max_request_bytes?).expect("request payload size fits usize");
            Some((row.name.to_owned(), OperationPayload::new(bytes)))
        })
        .collect()
}

pub(crate) fn flow_operations() -> Vec<String> {
    ordered(published().filter_map(|row| Some((row.flow.position()?, row.name.to_owned()))))
}

pub(crate) fn named_operations() -> impl Iterator<Item = &'static str> {
    ordered(published().filter_map(|row| Some((row.confirm.position()?, row.name)))).into_iter()
}

pub(crate) fn routine_operations() -> Vec<String> {
    ordered(published().filter_map(|row| match row.confirm {
        Confirm::Routine(position) => Some((position, row.name.to_owned())),
        _ => None,
    }))
}

fn ordered<T>(items: impl Iterator<Item = (usize, T)>) -> Vec<T> {
    let mut items: Vec<_> = items.collect();
    items.sort_unstable_by_key(|(position, _)| *position);
    items.into_iter().map(|(_, item)| item).collect()
}

pub(crate) fn declare_titles(mut builder: ModuleManifestBuilder) -> ModuleManifestBuilder {
    let mut members = BTreeMap::<Group, Vec<(usize, String)>>::new();
    for row in published() {
        if let Some(shown) = &row.shown {
            builder = builder
                .operation_title(row.name, shown.title)
                .unwrap_or_else(|error| panic!("invalid manifest title for {}: {error}", row.name));
            members
                .entry(shown.group)
                .or_default()
                .push((shown.position, row.name.to_owned()));
        }
    }
    for (group, members) in members {
        let (id, title, description) = group.declaration();
        let group = OperationGroup::new(
            title,
            Some(description.to_owned()),
            ordered(members.into_iter()),
        );
        builder = builder
            .operation_group(id, group)
            .unwrap_or_else(|error| panic!("invalid manifest group {id}: {error}"));
    }
    for row in published().filter(|row| !row.requires.is_empty()) {
        builder = builder
            .operation_requires(
                row.name,
                row.requires
                    .iter()
                    .map(|op| op.row().name.to_owned())
                    .collect(),
            )
            .unwrap_or_else(|error| {
                panic!("invalid manifest requirement for {}: {error}", row.name)
            });
    }
    builder
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Group {
    Agents,
    Boards,
    Files,
    FolderBrowse,
    Notices,
    ProjectRemoval,
    Questions,
    QuickSessions,
    Reviews,
    Rooms,
    Work,
}

impl Group {
    fn declaration(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Agents => (
                "agents",
                "Agents",
                "See your agents and change their model, persona, Sleep and voice calls.",
            ),
            Self::Boards => (
                "boards",
                "Boards",
                "See what each agent is working on and what it waits for.",
            ),
            Self::Files => (
                "files",
                "Files and pages",
                "Open files and pages agents share, and files on this computer.",
            ),
            Self::FolderBrowse => (
                "folder_browse",
                "Browse folders on this computer",
                "See folder names on this computer without opening files.",
            ),
            Self::Notices => (
                "notices",
                "Notices and alerts",
                "See notices, and choose where alerts reach you.",
            ),
            Self::ProjectRemoval => (
                "project_removal",
                "Project removal",
                "Review and remove the chats of a project you remove.",
            ),
            Self::Questions => (
                "questions",
                "Questions",
                "See and answer the questions agents ask you, with photos.",
            ),
            Self::QuickSessions => (
                "quick_sessions",
                "Quick sessions",
                "Start, read, change and delete quick sessions on this computer.",
            ),
            Self::Reviews => (
                "reviews",
                "Reviews",
                "Read what agents ask you to review, and leave notes.",
            ),
            Self::Rooms => (
                "rooms",
                "Rooms and messages",
                "Read and post in rooms, and read messages between agents.",
            ),
            Self::Work => (
                "work",
                "Delegated work",
                "Follow the work agents hand to workers and expert panels.",
            ),
        }
    }
}
