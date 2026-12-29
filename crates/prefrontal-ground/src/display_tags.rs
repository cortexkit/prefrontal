//! The plain form of a message that carries display tags, for places that show only
//! text: a phone's alert, a notice list, an older app. The chat keeps the message as
//! it was written.

use cortexkit_rich_ui_syntax::{parse, Expression, Kind, Mode, Node, Prop};

/// The tag language that the plain form was made from.
pub use cortexkit_rich_ui_syntax::DIALECT;

/// The message with its display tags as words: a link card as "title (host)", a badge
/// and coloured text as their text, a callout as "title: text". Markdown stays, and
/// so do tags in code, unknown tags and tags without their words.
pub fn plain(message: &str) -> String {
    if !message
        .as_bytes()
        .windows(2)
        .any(|pair| pair[0] == b'<' && pair[1].is_ascii_uppercase())
    {
        return message.to_owned();
    }
    let document = parse(message, Mode::Reply);
    if document.fallback {
        return message.to_owned();
    }
    let mut writer = Writer {
        source: message,
        at: 0,
        out: String::with_capacity(message.len()),
    };
    writer.nodes(&document.nodes);
    writer.copy_to(message.len());
    writer.out
}

struct Writer<'a> {
    source: &'a str,
    /// Everything before this byte is written.
    at: usize,
    out: String,
}

impl Writer<'_> {
    fn copy_to(&mut self, end: usize) {
        if let Some(text) = self.source.get(self.at..end) {
            self.out.push_str(text);
            self.at = end;
        }
    }

    fn nodes(&mut self, nodes: &[Node]) {
        for node in nodes {
            let words = match &node.kind {
                Kind::Tag { name, props, .. } => self.words(name, props, &node.children),
                _ => None,
            };
            if let Some(words) = words {
                self.copy_to(node.span.start);
                self.out.push_str(&words);
                self.at = node.span.end;
            } else {
                self.nodes(&node.children);
            }
        }
    }

    fn words(&self, name: &str, props: &[Prop], children: &[Node]) -> Option<String> {
        let inner = || {
            let (first, last) = (children.first()?, children.last()?);
            let mut inner = Writer {
                source: self.source,
                at: first.span.start,
                out: String::new(),
            };
            inner.nodes(children);
            inner.copy_to(last.span.end);
            Some(inner.out.trim().to_owned()).filter(|text| !text.is_empty())
        };
        match name {
            "LinkCard" => {
                let title = string(props, "title")?;
                let host = string(props, "href")
                    .and_then(|href| reqwest::Url::parse(href).ok())
                    .and_then(|href| href.host_str().map(str::to_owned));
                Some(match host {
                    Some(host) => format!("{title} ({host})"),
                    None => title.to_owned(),
                })
            }
            "Badge" => inner().or_else(|| string(props, "text").map(str::to_owned)),
            "Styled" => inner(),
            "Callout" => {
                let text = inner().or_else(|| string(props, "description").map(str::to_owned));
                match (string(props, "title"), text) {
                    (Some(title), Some(text)) => Some(format!("{title}: {text}")),
                    (Some(title), None) => Some(title.to_owned()),
                    (None, text) => text,
                }
            }
            _ => None,
        }
    }
}

fn string<'a>(props: &'a [Prop], name: &str) -> Option<&'a str> {
    let prop = props.iter().find(|prop| prop.name == name)?;
    let text = match &prop.value.kind {
        Kind::Expression(Expression::String(text)) | Kind::Text(text) | Kind::Literal(text) => text,
        _ => return None,
    };
    Some(text.trim()).filter(|text| !text.is_empty())
}

#[cfg(test)]
mod tests {
    use super::plain;

    #[test]
    fn tags_become_their_words_and_the_rest_stays() {
        for (message, expected) in [
            (
                "It's up.\n\n<LinkCard href=\"https://example.test/a/b?c=1\" title=\"Read the guide\" />\n",
                "It's up.\n\nRead the guide (example.test)\n",
            ),
            (
                "Tests finished. <Badge tone=\"success\">17 passed</Badge> <Badge text=\"1 failed\" tone=\"danger\" />",
                "Tests finished. 17 passed 1 failed",
            ),
            (
                "<Styled>Sizes from **now**.</Styled> See [the log](/tmp/a.log:3).",
                "Sizes from **now**. See [the log](/tmp/a.log:3).",
            ),
            (
                "<Callout tone=\"warning\" title=\"testPaging failed\">\nThe page is <Badge>empty</Badge>.\n</Callout>",
                "testPaging failed: The page is empty.",
            ),
            (
                "- one <Badge>new</Badge>\n- two",
                "- one new\n- two",
            ),
        ] {
            assert_eq!(plain(message), expected);
        }
    }

    #[test]
    fn code_unknown_tags_and_broken_tags_stay_as_written() {
        for message in [
            "`<Badge>new</Badge>` is a tag.",
            "```\n<LinkCard href=\"https://example.test\" title=\"A\" />\n```",
            "A `Vec<String>` and a Vec<String> and 1 < 2.",
            "<Unknown title=\"A\" />",
            "<LinkCard href=\"https://example.test\" />",
            "<Badge>never closed",
        ] {
            assert_eq!(plain(message), message);
        }
    }
}
