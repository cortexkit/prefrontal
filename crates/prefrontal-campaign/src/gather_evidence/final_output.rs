use prefrontal_core::evidence::types::OmissionWhy;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatherFinalOutput {
    pub interpretation: String,
    pub snippets: Vec<GatherFinalSnippet>,
    pub omissions: Vec<GatherFinalOmission>,
    pub answers: Vec<prefrontal_base::gather::reply::GatherReplyAnswer>,
    pub unanswered: Vec<prefrontal_base::gather::reply::GatherReplyUnanswered>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatherFinalSnippet {
    pub id: String,
    pub path: String,
    pub start_line: u32,
    pub end_line: u32,
    pub language: Option<String>,
    pub complete: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatherFinalOmission {
    pub id: String,
    pub what: String,
    pub why: OmissionWhy,
    pub detail: String,
}

pub fn parse_gather_final_output(
    text: &str,
) -> Result<GatherFinalOutput, prefrontal_base::gather::reply::GatherReplyRefusal> {
    parse_gather_final_output_with_repairs(text).map(|(output, _)| output)
}

/// Decode a gather's final reply and return its repairs for the harvest to record.
pub fn parse_gather_final_output_with_repairs(
    text: &str,
) -> Result<
    (
        GatherFinalOutput,
        Vec<prefrontal_base::gather::reply::GatherReplyRepair>,
    ),
    prefrontal_base::gather::reply::GatherReplyRefusal,
> {
    let (draft, dropped) = prefrontal_base::gather::reply::decode_gather_reply_with_repairs(text)?;
    Ok((
        GatherFinalOutput {
            interpretation: draft.interpretation,
            snippets: draft
                .snippets
                .into_iter()
                .map(|snippet| GatherFinalSnippet {
                    id: snippet.id,
                    path: snippet.path,
                    start_line: snippet.start_line,
                    end_line: snippet.end_line,
                    language: snippet.language,
                    complete: snippet.complete,
                })
                .collect(),
            omissions: draft
                .omissions
                .into_iter()
                .map(|omission| GatherFinalOmission {
                    id: omission.id,
                    what: omission.what,
                    why: omission.why,
                    detail: omission.detail,
                })
                .collect(),
            answers: draft.answers,
            unanswered: draft.unanswered,
        },
        dropped,
    ))
}
