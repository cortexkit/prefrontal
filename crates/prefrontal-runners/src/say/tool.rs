use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool};
use serde_json::Value;

pub const NAME: &str = "say";
pub const DESCRIPTION: &str =
    include_str!("../../../prefrontal-core-module/src/say/description.txt").trim_ascii_end();

pub fn input_schema() -> Value {
    serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/src/say/schema.json"
    ))
    .expect("say schema decodes")
}

pub fn catalog_tool() -> CatalogTool {
    use cortexkit_role_tool_provider::result::ResultFormat;
    let schema = input_schema();
    CatalogTool::new(
        NAME,
        schema_digest(&schema).expect("say schema canonicalizes"),
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    )
    .with_version(crate::forwarding_provider::owned_version(NAME))
    .with_capabilities(vec![crate::runner_head_tools::CAPABILITY.into()])
    .with_description(DESCRIPTION)
    .with_result_format(ResultFormat::ToolResultV1)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::input::{Input, Media};
    use super::input_schema;

    #[test]
    fn path_name_and_link_metadata_are_accepted_by_schema_and_parser() {
        let schema = input_schema();
        let media = &schema["properties"]["media"]["items"]["oneOf"];
        assert_eq!(media[0]["properties"]["name"]["type"], "string");
        assert!(media[0]["properties"].get("title").is_none());
        assert_eq!(media[2]["properties"]["title"]["type"], "string");
        assert_eq!(media[2]["properties"]["description"]["type"], "string");

        let input = Input::parse(json!({"text":"Hello", "media":[
            {"path":"a", "name":"Attachment"},
            {"url":"https://example.com", "title":"Link", "description":"Details"},
        ]}))
        .unwrap();
        assert!(
            matches!(&input.media[0], Media::Path { name: Some(name), .. } if name == "Attachment")
        );
        assert!(
            matches!(&input.media[1], Media::Link { title: Some(title), description: Some(description), .. } if title == "Link" && description == "Details")
        );
    }
}
