use super::*;
use crate::consult::runtime::select_evidence_lines;
use crate::consult::service_items::EvidenceIncludeRecord;
use sha2::{Digest, Sha256};

const PATH: &str = "Sources/Client.swift";

fn fixture(scratch: &prefrontal_test_support::ScratchDir) -> ConsultGatherRegistryContext {
    let root = scratch.path().to_path_buf();
    std::fs::create_dir_all(root.join("Sources")).unwrap();
    let text = (1..=30)
        .map(|n| format!("source {n}\n"))
        .collect::<String>();
    let source_hash = format!("{:x}", Sha256::digest(text.as_bytes()));
    let source_bytes = text.len() as u64;
    let (excerpt, selection) =
        select_evidence_lines(text.into_bytes(), &[(20, 22), (24, 26)], None, "HEAD").unwrap();
    std::fs::write(root.join(PATH), &excerpt).unwrap();
    ConsultGatherRegistryContext {
        excluded_prefixes: Vec::new(),
        git_head: Some("head".into()),
        gather_root: Some(root),
        allowed_source_tools: None,
        max_package_tokens: None,
        frozen_excerpts: vec![EvidenceIncludeRecord {
            path: PATH.into(),
            sha256: format!("{:x}", Sha256::digest(&excerpt)),
            bytes: excerpt.len() as u64,
            file_sha256: Some(source_hash),
            file_bytes: Some(source_bytes),
            placed_bytes: Some(excerpt.len() as u64),
            prompt_named: false,
            foreign: None,
            selection: Some(selection),
            image: false,
            skip_reason: None,
        }],
    }
}

fn pointer(start_line: u32, end_line: u32) -> GatherFinalSnippet {
    GatherFinalSnippet {
        id: format!("read-{start_line}-{end_line}"),
        path: PATH.into(),
        start_line,
        end_line,
        language: None,
        complete: None,
    }
}

#[test]
fn citation_inside_a_frozen_excerpt_uses_original_coordinates() {
    let scratch = prefrontal_test_support::ScratchDir::new("athena-excerpt");
    let context = fixture(&scratch);
    let mut citation = pointer(25, 26);
    citation.path = scratch.path().join(PATH).to_string_lossy().into_owned();
    let prepared =
        prepare_consult_evidence_drafts(&context, final_snippet_draft("head", citation)).unwrap();
    let EvidencePayload::Snippet(snippet) = &prepared[0].0.payload else {
        panic!("expected a resolved snippet");
    };
    assert_eq!(
        (
            snippet.start_line,
            snippet.end_line,
            snippet.file_total_lines
        ),
        (25, 26, 30)
    );
    assert_eq!(snippet.text, "source 25\nsource 26\n");
    assert_eq!(snippet.path, PATH);
    assert_eq!(
        snippet.source_sha256,
        context.frozen_excerpts[0].file_sha256
    );

    let overlay = scratch.path().join(PATH);
    let text = std::fs::read_to_string(&overlay)
        .unwrap()
        .replace("source 25", "edited 25");
    std::fs::write(&overlay, text).unwrap();
    assert!(matches!(
        prepare_consult_evidence_drafts(&context, final_snippet_draft("head", pointer(25, 26))),
        Err(EvidenceRuntimeError::Invalid(_))
    ));
}

#[test]
fn citation_outside_a_frozen_excerpt_is_not_an_unresolvable_snippet() {
    let scratch = prefrontal_test_support::ScratchDir::new("athena-excerpt");
    let context = fixture(&scratch);
    let mut omissions = Vec::new();
    let mut deferred = Vec::new();
    let mut accepted = Vec::new();
    ingest_consult_gather_final_output_with(
        &context,
        "review",
        GatherFinalOutput {
            interpretation: "review".into(),
            snippets: vec![
                pointer(2, 3),
                pointer(21, 22),
                pointer(24, 25),
                pointer(22, 24),
            ],
            omissions: vec![],
            answers: vec![],
            unanswered: vec![],
        },
        |draft| {
            if let EvidencePayload::Omission(omission) = &draft.payload {
                omissions.push(omission.clone());
            } else {
                for (prepared, _) in prepare_consult_evidence_drafts(&context, draft)? {
                    if let EvidencePayload::Snippet(snippet) = prepared.payload {
                        accepted.push((snippet.start_line, snippet.end_line));
                    }
                }
            }
            Ok(())
        },
        &mut deferred,
    );
    assert_eq!(accepted, [(21, 22), (24, 25)]);
    assert!(deferred.is_empty());
    assert_eq!(omissions.len(), 2);
    for omission in omissions {
        assert!(
            omission.what.contains("outside the frozen excerpt"),
            "{omission:?}"
        );
        assert!(!omission.what.contains("unresolvable snippet"));
    }
}
