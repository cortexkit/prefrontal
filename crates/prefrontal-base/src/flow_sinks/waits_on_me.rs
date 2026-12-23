use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(rename = "stamp")]
    _stamp: prefrontal_core_store::flow_install::FlowBoardStamp,
    cursor: Option<String>,
    limit: Option<usize>,
}

fn refusal(code: &'static str, message: &str) -> SinkError {
    SinkError {
        code,
        message: message.to_string(),
        detail: None,
    }
}

pub(super) fn scope_required() -> SinkError {
    refusal(
        "sink_flow_stamp_required",
        "board.waits_on_me answers only Basal's flow-scoped carrier.",
    )
}

pub(super) fn read(
    store: &AlfonsoCoreStore,
    params: Value,
    authority: FlowSinkAuthority<'_>,
    now: u64,
) -> Result<Value, SinkError> {
    let FlowSinkAuthority::Basal { agent_id, .. } = authority;
    let agent = agent_id.filter(|id| !id.is_empty()).ok_or_else(|| {
        refusal(
            "board_waits_on_me_agent_required",
            "board.waits_on_me needs an agent on the daemon's flow stamp. Use an instance bound to an agent; global and workspace instances have none.",
        )
    })?;
    let request: Request = decode(params)?;
    let limit = request.limit.unwrap_or(BOARD_READ_PAGE_CAP);
    if !(1..=BOARD_READ_PAGE_CAP).contains(&limit) {
        return Err(refusal(
            "sink_item_invalid",
            "Pass a limit from 1 to 16 items per page.",
        ));
    }
    let cursor = request.cursor.as_deref().map(parse_cursor).transpose()?;
    let now = now.min(i64::MAX as u64) as i64;
    let rows = store.flow_board_waits_on_agent(agent, cursor.as_ref(), limit + 1, now)?;
    render_page(rows, limit)
}

fn parse_cursor(cursor: &str) -> Result<[String; 3], SinkError> {
    let invalid_cursor = || {
        refusal(
            "sink_item_invalid",
            "For cursor, pass the next_cursor that board.waits_on_me returned.",
        )
    };
    if cursor.len() > 256 || cursor.chars().any(char::is_control) {
        return Err(invalid_cursor());
    }
    let parts: [String; 3] = serde_json::from_str(cursor).map_err(|_| invalid_cursor())?;
    if parts
        .iter()
        .any(|part| part.is_empty() || part.chars().any(char::is_control))
    {
        return Err(invalid_cursor());
    }
    Ok(parts)
}

fn page(items: Vec<Value>, next_cursor: Option<&str>) -> Value {
    json!({"items":items,"next_cursor":next_cursor,"page_cap":BOARD_READ_PAGE_CAP})
}

pub(super) fn render_page(
    rows: impl IntoIterator<Item = ([String; 3], Value)>,
    limit: usize,
) -> Result<Value, SinkError> {
    let mut rows = rows.into_iter().peekable();
    let mut items = Vec::new();
    let mut array_bytes = 0;
    let mut next_cursor = None;
    while let Some((key, entry)) = rows.next() {
        let candidate_cursor = rows.peek().map(|_| {
            serde_json::to_string(&key).expect("a cursor made of strings always serializes")
        });
        let envelope_bytes = board_read_json_len(&page(Vec::new(), candidate_cursor.as_deref()));
        let entry_bytes = usize::from(!items.is_empty()) + board_read_json_len(&entry);
        if envelope_bytes + array_bytes + entry_bytes >= BOARD_READ_PAGE_BYTES {
            if items.is_empty() {
                return Err(refusal(
                    "board_waits_on_me_item_too_large",
                    "One waiting item is larger than the 256 KiB page limit, so it can't be returned.",
                ));
            }
            break;
        }
        array_bytes += entry_bytes;
        items.push(entry);
        next_cursor = candidate_cursor;
        if items.len() == limit {
            break;
        }
    }
    Ok(page(items, next_cursor.as_deref()))
}
