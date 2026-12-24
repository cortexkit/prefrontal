use super::*;

fn read_args(ask: &str, artifact: &str) -> Value {
    json!({"action":"read", "id":ask, "attachment":artifact})
}

fn current(f: &Fixture, ask: &str) -> String {
    f.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone()
}

async fn file_ask(module: &mut ModuleHarness, route: RouteHandle, path: &Path) -> String {
    let (_, created) = call(
        module,
        route,
        "ask",
        json!({
            "question":"Open this file?", "attachments":[{"path":path, "title":"Draft"}]
        }),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    reply_text(&created).split_once(" · ").unwrap().0.to_owned()
}

#[tokio::test]
async fn history_attachments_are_opt_in_and_keep_their_own_contents() {
    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("draft.md");
    let old_text = "# Earlier secret";
    let new_text = "# Current secret";
    std::fs::write(&path, old_text).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let direct = f.bind(&mut module, RUNNER, 960).await;
    let ask = file_ask(&mut module, direct, &path).await;
    let old = current(&f, &ask);
    std::fs::write(&path, new_text).unwrap();
    let (_, updated) = call(
        &mut module,
        direct,
        "ask",
        json!({
            "action":"update", "id":ask, "attachments":[{"title":"Draft", "path":path}]
        }),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    let new = current(&f, &ask);
    assert_ne!(old, new);
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    for route in [direct, program] {
        let (_, metadata) = call(
            &mut module,
            route,
            "ask",
            json!({"action":"read", "id":ask}),
        )
        .await;
        assert_eq!(metadata["isError"], false, "{metadata}");
        assert!(reply_text(&metadata).contains(&new));
        assert!(!metadata.to_string().contains(new_text));
        assert!(!metadata.to_string().contains(old_text));
        for id in [&old, &new] {
            let (_, opened) = call(&mut module, route, "ask", read_args(&ask, id)).await;
            let content = if id == &old { old_text } else { new_text };
            assert_eq!(opened["isError"], false, "{opened}");
            assert_eq!(
                reply_text(&opened),
                format!("Draft · text/markdown · {} bytes\n{content}", content.len())
            );
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_read_requires_ask_visibility_and_membership() {
    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("other.md");
    std::fs::write(&path, "A private file").unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let attached = file_ask(&mut module, route, &path).await;
    let artifact = current(&f, &attached);
    let empty = seed_ask_list_question(&f, &f.head.session, 99, 1, "A different ask?");
    let (_, refusal) = call(&mut module, route, "ask", read_args(&empty, &artifact)).await;
    assert_eq!(refusal["errorCode"], "invalid_request", "{refusal}");
    assert_eq!(
        refusal["structuredContent"]["message"],
        format!(
        "{artifact} isn't attached to this question. ask(action=\"read\") lists its attachments."
    )
    );
    f.state.store.record_with_attachments_and_artifacts(
            &serde_json::from_value(json!({
                "requestID":"ask-private", "recipientKind":"parent_session", "askerSessionID":"child-filer",
                "parentSessionID":"unrelated-parent", "question":"A child's ask?"
            })).unwrap(),
            &[], std::slice::from_ref(&artifact), 262_144,
        ).unwrap();
    let (_, denied) = call(
        &mut module,
        route,
        "ask",
        read_args("ask-private", &artifact),
    )
    .await;
    let (_, absent) = call(
        &mut module,
        route,
        "ask",
        read_args("ask-missing", &artifact),
    )
    .await;
    let (_, plain_denied) = call(
        &mut module,
        route,
        "ask",
        json!({"action":"read", "id":"ask-private"}),
    )
    .await;
    assert_eq!(denied, absent);
    assert_eq!(denied, plain_denied);
    assert_eq!(denied["errorCode"], "not_found", "{denied}");
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_read_rejects_other_action_and_clarification_selectors() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let id = seed_ask_list_question(&f, &f.head.session, 1, 1, "Read this?");
    for fields in [
        json!({"action":"list"}),
        json!({"entries":"all"}),
        json!({"query":"answer"}),
    ] {
        let mut args = read_args(&id, "art_0000000000000000");
        args.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (_, result) = call(&mut module, route, "ask", args).await;
        assert_eq!(result["errorCode"], "invalid_argument", "{result}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_text_pages_join_exactly_across_utf8_and_line_boundaries() {
    use prefrontal_base::tool_result_pages::{self as pages, FRAGMENT_NOTE, MORE_NOTICE};

    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("drawing.svg");
    let text = format!(
        "<svg>\n{}\n{}</svg>",
        "🦀".repeat(18_000),
        "abc\r\n".repeat(400)
    );
    std::fs::write(&path, &text).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let ask = file_ask(&mut module, route, &path).await;
    let artifact = current(&f, &ask);
    let mut args = read_args(&ask, &artifact);
    let mut recovered = String::new();
    let mut replies = 0;
    loop {
        let (_, reply) = call(&mut module, route, "ask", args.clone()).await;
        assert_eq!(reply["isError"], false, "{reply}");
        let text = reply_text(&reply);
        assert!(pages::fits(text, pages::MAX_MODEL_VISIBLE_BYTES));
        replies += 1;
        assert!(replies <= 100, "paging must make progress");
        let (body, next) = text
            .split_once(&format!("\n{MORE_NOTICE}\n"))
            .map_or((text, None), |(body, next)| (body, Some(next)));
        recovered.push_str(
            body.strip_suffix(&format!("\n[{FRAGMENT_NOTE}]\n"))
                .unwrap_or(body),
        );
        let Some(next) = next else {
            break;
        };
        let offset = args["offset"].as_u64().unwrap_or(0);
        args = serde_json::from_str(next).unwrap();
        assert_eq!(args["id"], ask);
        assert_eq!(args["attachment"], artifact);
        assert!(args["offset"].as_u64().unwrap() > offset);
        assert_eq!(args["offset"].as_u64().unwrap() as usize, recovered.len());
    }
    assert!(replies > 1);
    assert_eq!(
        recovered,
        format!("Draft · image/svg+xml · {} bytes\n{text}", text.len())
    );
    module.shutdown().await;
}

fn png(width: u32, height: u32, rgb: &[u8]) -> Vec<u8> {
    use image::ImageEncoder as _;
    let mut encoded = Vec::new();
    image::codecs::png::PngEncoder::new(&mut encoded)
        .write_image(rgb, width, height, image::ExtendedColorType::Rgb8)
        .unwrap();
    encoded
}

fn image_part(result: &Value) -> &Value {
    assert_eq!(result["isError"], false, "{result}");
    assert_eq!(result["content"].as_array().unwrap().len(), 2);
    assert_eq!(result["content"][1]["type"], "image");
    assert!(result["structuredContent"].is_null());
    &result["content"][1]
}

#[tokio::test]
async fn attachment_png_is_a_content_block_and_large_pngs_are_shown_smaller() {
    use base64::engine::general_purpose::STANDARD;

    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("draft.png");
    let original = png(2200, 1, &vec![50; 2200 * 3]);
    std::fs::write(&path, &original).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let direct = f.bind(&mut module, RUNNER, 960).await;
    let ask = file_ask(&mut module, direct, &path).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    for route in [direct, program] {
        let (_, result) = call(
            &mut module,
            route,
            "ask",
            read_args(&ask, &current(&f, &ask)),
        )
        .await;
        let image = image_part(&result);
        assert_eq!(
            reply_text(&result),
            format!("Draft · image/png · {} bytes", original.len())
        );
        assert_eq!(image["mimeType"], "image/png");
        assert_eq!(image["data"], STANDARD.encode(&original));
    }
    let mut pattern = 42u32;
    let rgb: Vec<_> = (0..1200 * 1100 * 3)
        .map(|_| {
            pattern = pattern.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (pattern >> 24) as u8
        })
        .collect();
    let large = png(1200, 1100, &rgb);
    assert!(large.len() > 2 * 1024 * 1024);
    std::fs::write(&path, &large).unwrap();
    let (_, updated) = call(
        &mut module,
        direct,
        "ask",
        json!({
            "action":"update", "id":ask, "attachments":[{"title":"Draft", "path":path}]
        }),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    let (_, result) = call(
        &mut module,
        direct,
        "ask",
        read_args(&ask, &current(&f, &ask)),
    )
    .await;
    let image = image_part(&result);
    assert_eq!(image["mimeType"], "image/png");
    let rendered = STANDARD.decode(image["data"].as_str().unwrap()).unwrap();
    assert!(rendered.len() <= 2 * 1024 * 1024);
    let rendered = image::load_from_memory(&rendered).unwrap();
    assert!(rendered.width() < 1200 && rendered.height() < 1100);
    assert_eq!(
        reply_text(&result),
        format!(
            "Draft · image/png · {} bytes. Shown smaller: {}×{} instead of 1200×1100.",
            large.len(),
            rendered.width(),
            rendered.height(),
        )
    );
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_other_types_and_unreadable_pictures_are_refused() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    for (extension, mime, reason) in [
        (
            "pdf",
            "application/pdf",
            "only text and images can be read here.",
        ),
        ("png", "image/png", "it couldn't be read as a picture."),
    ] {
        let path = f.head.route_origin_path.join(format!("draft.{extension}"));
        std::fs::write(&path, b"broken").unwrap();
        let ask = file_ask(&mut module, route, &path).await;
        let (_, result) = call(
            &mut module,
            route,
            "ask",
            read_args(&ask, &current(&f, &ask)),
        )
        .await;
        assert_eq!(result["errorCode"], "invalid_request", "{result}");
        assert_eq!(
            result["structuredContent"]["message"],
            format!("Draft is a {mime} file of 6 bytes; {reason}")
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_gif_and_webp_pass_through_only_inside_the_picture_budget() {
    use base64::engine::general_purpose::STANDARD;

    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    for (extension, fixture) in [
        (
            "gif",
            "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7",
        ),
        (
            "webp",
            "UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA",
        ),
    ] {
        let mime = format!("image/{extension}");
        let path = f.head.route_origin_path.join(format!("draft.{extension}"));
        let mut bytes = STANDARD.decode(fixture).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let ask = file_ask(&mut module, route, &path).await;
        let (_, result) = call(
            &mut module,
            route,
            "ask",
            read_args(&ask, &current(&f, &ask)),
        )
        .await;
        let image = image_part(&result);
        assert_eq!(image["mimeType"], mime);
        assert_eq!(image["data"], fixture);

        bytes.resize(2 * 1024 * 1024 + 1, 0);
        std::fs::write(&path, &bytes).unwrap();
        let (_, updated) = call(
            &mut module,
            route,
            "ask",
            json!({
                "action":"update", "id":ask, "attachments":[{"title":"Draft", "path":path}]
            }),
        )
        .await;
        assert_eq!(updated["isError"], false, "{updated}");
        let (_, result) = call(
            &mut module,
            route,
            "ask",
            read_args(&ask, &current(&f, &ask)),
        )
        .await;
        assert_eq!(result["errorCode"], "invalid_request", "{result}");
        assert_eq!(
            result["structuredContent"]["message"],
            format!(
                "Draft is a {mime} file of {} bytes; that's too large to read here.",
                bytes.len(),
            )
        );
    }
    module.shutdown().await;
}
