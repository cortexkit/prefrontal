use super::*;

const CONTRACT: &str = "prefrontal/worker.swe@1";
const PERSONA_PROMPT: &[u8] = b"# Test-vector persona prompt\n";
const ROLE_PROMPT: &[u8] = b"# Test-vector role prompt\n";

fn role_package(name: &str, version: &str) -> TestPackage {
    role_with(
        name,
        version,
        CONTRACT,
        &["code.read/v1", "code.edit/v1"],
        ROLE_PROMPT,
    )
}

fn role_with(
    name: &str,
    version: &str,
    contract: &str,
    tags: &[&str],
    prompt: &[u8],
) -> TestPackage {
    pack_version(
        PackageKind::Role,
        name,
        version,
        json!({"prompt": PROMPT, "implements": contract, "capabilities": tags}),
        &[(PROMPT, prompt)],
    )
}

fn delegation(name: &str) -> Value {
    json!({"delegates_to": {(CONTRACT): name}})
}

async fn run_check(packages: &[TestPackage]) -> Value {
    let root = root();
    let (reader, _) = check_reader(root.path(), packages);
    let pins: Vec<_> = packages.iter().map(|pkg| pkg.pin.clone()).collect();
    check(&reader, &pins, &[packages[0].pin.name.as_str()]).await
}

fn assert_delegate_refusal(result: Value, package: &str, version: &str, code: &str, detail: Value) {
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["refusals"].as_array().unwrap().len(), 1, "{result}");
    let refusal = &result["refusals"][0];
    assert_eq!(refusal["package"], package, "{result}");
    assert_eq!(refusal["version"], version, "{result}");
    assert_eq!(refusal["code"], code, "{result}");
    for (field, expected) in detail.as_object().unwrap() {
        assert_eq!(refusal["detail"][field], *expected, "{result}");
    }
}
#[tokio::test]
async fn catalog_persona_checks_the_delegate_kind_and_contract() {
    let name = "@t/role-mason";
    let head = "@t/head";
    let persona = || persona_with(head, delegation(name), PERSONA_PROMPT);
    assert_refusal(
        &[persona(), skill(name)],
        head,
        "persona_reference_kind",
        json!({"field": "body.delegates_to", "reference": name}),
        true,
    )
    .await;
    assert_refusal(
        &[
            persona(),
            role_with(
                name,
                "1.0.0",
                "prefrontal/reader@1",
                &["code.read/v1"],
                ROLE_PROMPT,
            ),
        ],
        head,
        "persona_delegate_mismatch",
        json!({"field": "body.delegates_to", "contract": CONTRACT, "reference": name}),
        true,
    )
    .await;
}

#[tokio::test]
async fn catalog_persona_delegate_checks_role_rules_in_refusal_order() {
    let head = "@t/head";
    let role = "@t/role-mason";
    let reader = "prefrontal/reader@1";
    let unknown = "prefrontal/unknown@1";
    for (binding, implements, tags, prompt, code, field) in [
        (
            reader,
            unknown,
            &[][..],
            &b"\xff"[..],
            "role_prompt_invalid",
            "body.prompt",
        ),
        (
            reader,
            unknown,
            &[][..],
            ROLE_PROMPT,
            "role_contract_unknown",
            "body.implements",
        ),
        (
            reader,
            CONTRACT,
            &[][..],
            ROLE_PROMPT,
            "persona_delegate_mismatch",
            "body.delegates_to",
        ),
        (
            reader,
            CONTRACT,
            &["code.read/v1", "code.edit/v1"][..],
            ROLE_PROMPT,
            "persona_delegate_mismatch",
            "body.delegates_to",
        ),
        (
            CONTRACT,
            CONTRACT,
            &["code.read/v1"][..],
            ROLE_PROMPT,
            "role_capability_refused",
            "body.capabilities[]",
        ),
    ] {
        let persona = persona_with(
            head,
            json!({"delegates_to": {(binding): role}}),
            PERSONA_PROMPT,
        );
        let persona_version = persona.pin.version.clone();
        let worker = role_with(role, "2.1.0", implements, tags, prompt);
        let (package, version, detail) = if code == "persona_delegate_mismatch" {
            (
                head,
                persona_version.as_str(),
                json!({"field": field, "contract": binding, "reference": role}),
            )
        } else {
            (role, "2.1.0", json!({"field": field}))
        };
        assert_delegate_refusal(
            run_check(&[persona, worker]).await,
            package,
            version,
            code,
            detail,
        );
    }
}

#[tokio::test]
async fn catalog_persona_delegates_refuse_templates_with_the_role_identity_and_check() {
    use crate::persona::template::codes;
    use crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL;

    let reader = "prefrontal/reader@1";
    let role = "@t/role-reader";
    for (prompt, check) in [
        ("---\nname: reader\n---\nPrompt", "role_frontmatter_present"),
        (
            "{% if false %}{% from 'other' import name %}{% endif %}",
            "role_template_import",
        ),
        (
            "{% if tools.grep and harness.capabilities.remote_runs %}P{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if contract['text'] %}P{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        ("Use `grep`.", ROLE_BARE_TOOL_LITERAL),
    ] {
        let persona = persona_with(
            "@t/head",
            json!({"delegates_to": {(reader): role}}),
            PERSONA_PROMPT,
        );
        let worker = role_with(role, "2.1.0", reader, &["code.read/v1"], prompt.as_bytes());
        assert_delegate_refusal(
            run_check(&[persona, worker]).await,
            role,
            "2.1.0",
            "role_template_invalid",
            json!({"field": "body.prompt", "check": check}),
        );
    }
}

#[tokio::test]
async fn catalog_persona_delegate_checks_roles_in_each_layer() {
    let base_name = "@t/base";
    let first = "@t/first-role";
    let second = "@t/second-role";
    let check_layers = |first_role: TestPackage, second_role: TestPackage| async move {
        let base = persona_with(base_name, delegation(first), PERSONA_PROMPT);
        let mut body = delegation(second);
        body["extends"] = json!(base_name);
        let head = persona_with("@t/head", body, PERSONA_PROMPT);
        run_check(&[head, base, second_role, first_role]).await
    };
    let good = |name| role_package(name, "1.0.0");
    let bad = |name| role_with(name, "2.0.0", CONTRACT, &[], ROLE_PROMPT);
    let accepted = check_layers(good(first), good(second)).await;
    assert_eq!(accepted["ok"], true, "{accepted}");
    for name in [first, second] {
        let role = |candidate| {
            if name == candidate {
                bad(candidate)
            } else {
                good(candidate)
            }
        };
        assert_delegate_refusal(
            check_layers(role(first), role(second)).await,
            name,
            "2.0.0",
            "role_capability_refused",
            json!({"field": "body.capabilities[]"}),
        );
    }
}
