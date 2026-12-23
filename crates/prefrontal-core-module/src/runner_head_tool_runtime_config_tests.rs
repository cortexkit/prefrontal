use super::*;

fn config(f: &Fixture, config: Value) {
    prefrontal_core_module::core_config::applied::fixtures::publish_project(
        f.state.manager.core_config_files(),
        &f.head.route_origin_path,
        config,
    );
}

#[tokio::test]
async fn worker_tool_admission_ignores_head_tool_settings() {
    let f = Fixture::new(&[]).await;
    let mut worker = f.head.clone();
    worker.scope.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Worker;
    config(&f, json!({"remote_tools":{"enabled":false}}));
    check_head_tool_config(&f.state, &worker, "browser_use").unwrap();
}
