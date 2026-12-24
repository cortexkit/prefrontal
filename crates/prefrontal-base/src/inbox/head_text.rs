use std::borrow::Cow;

use prefrontal_core_store::inbox::InboxItem;

use crate::fetch_plan::head_text_tools::HeadText;

/// Older ask notices store the generated footer with the message body. Match
/// only the trailing footer for that family; the question and its details may
/// contain examples of tool calls that are part of the author's message.
pub(super) fn notice_body<'a>(
    item: &InboxItem,
    body: &'a str,
    served: &dyn Fn(&str) -> bool,
) -> Cow<'a, str> {
    let mut body = Cow::Borrowed(body);
    if matches!(
        item.family.as_str(),
        "ask_wake" | "parent_question_reminder" | "user_clarification"
    ) {
        replace_excerpt(
            &mut body,
            HeadText::InboxExcerpt,
            served,
            "inbox action read with this item's item_id.",
        );
        replace_footer(&mut body, HeadText::AskSource, served, |text| {
            text.strip_suffix("\n[Read the full source with ask.get or work(show).]")
        });
    }
    if item.family == "user_clarification" {
        if let Some(id) = item.source["key"].as_str() {
            let footer = format!(
                "\nRespond by calling exactly:\nask(action=\"append\", id=\"{id}\", text=\"...\")"
            );
            replace_footer(&mut body, HeadText::Clarification, served, |text| {
                text.strip_suffix(&footer)
            });
        }
    } else if matches!(
        item.family.as_str(),
        "ask_wake" | "parent_question_reminder"
    ) {
        // Peel off the pause line first so the two-line reply footer is still
        // at the end when we inspect it below.
        let pause = body
            .rsplit_once("\nTo hold it on purpose, pause it: work(action=\"pause\", id=\"")
            .filter(|(_, suffix)| {
                suffix
                    .split_once('"')
                    .is_some_and(|(_, tail)| tail == "); answer and resume when ready.")
            });
        let (question, pause) =
            pause.map_or((body.as_ref(), ""), |(main, _)| (main, &body[main.len()..]));
        let original = question;
        let mut question = Cow::Borrowed(question);
        replace_footer(&mut question, HeadText::QuestionReply, served, |text| {
            let (prefix, id) = text.rsplit_once("\nFull ask: work(action=\"show\", id=\"")?;
            let id = id.strip_suffix("\")")?;
            // The answer goes to the question's id, the full ask is read by
            // the worker's or the item's. Older notices name that one twice.
            let (question, answer) =
                prefix.rsplit_once("\n\nReply with work(action=\"prompt\", id=\"")?;
            let answer = answer.strip_suffix("\", prompt=\"<your answer>\").")?;
            (!id.contains('"') && !answer.contains('"')).then_some(question)
        });
        if !pause.is_empty() || question != original {
            let pause = if pause.is_empty() {
                String::new()
            } else {
                HeadText::QuestionPause.when_available(served, || pause.into())
            };
            // The stored pause line starts with its own newline; a fallback
            // line doesn't.
            body = Cow::Owned(if pause.is_empty() || pause.starts_with('\n') {
                format!("{question}{pause}")
            } else {
                format!("{question}\n{pause}")
            });
        }
    }
    body
}

pub(super) fn completion_body<'a>(body: &'a str, served: &dyn Fn(&str) -> bool) -> Cow<'a, str> {
    let mut body = Cow::Borrowed(body);
    replace_excerpt(
        &mut body,
        HeadText::CompletionExcerpt,
        served,
        "work(\"show\", id=",
    );
    body
}

fn replace_excerpt(
    body: &mut Cow<'_, str>,
    entry: HeadText,
    served: &dyn Fn(&str) -> bool,
    pointer: &str,
) {
    replace_footer(body, entry, served, |text| {
        let (body, footer) =
            text.rsplit_once("\n[This notice was cut to fit the inbox. Read the full text with ")?;
        (footer.ends_with(".]") && footer.starts_with(pointer) && !footer.contains('\n'))
            .then_some(body)
    });
}

fn replace_footer(
    body: &mut Cow<'_, str>,
    entry: HeadText,
    served: &dyn Fn(&str) -> bool,
    without_footer: impl FnOnce(&str) -> Option<&str>,
) {
    if entry.tools().iter().all(|tool| served(tool)) {
        return;
    }
    if let Some(before) = without_footer(body) {
        let fallback = entry.when_available(served, String::new);
        *body = Cow::Owned(format!("{before}\n{fallback}"));
    }
}
