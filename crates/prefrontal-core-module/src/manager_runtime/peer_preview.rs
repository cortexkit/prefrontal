//! Test-only renderers for peer-message previews, kept beside the runtime
//! tests that compare against them.

const NOTICE_PREVIEW_CHARS: usize = 50;

pub(super) fn escape_peer_attr(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\r', "&#13;")
        .replace('\n', "&#10;")
}

pub(super) fn truncate_peer_preview(body: &str) -> String {
    let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= NOTICE_PREVIEW_CHARS {
        return collapsed;
    }
    let mut preview: String = collapsed.chars().take(NOTICE_PREVIEW_CHARS).collect();
    preview = preview.trim_end().to_string();
    preview.push('…');
    preview
}
