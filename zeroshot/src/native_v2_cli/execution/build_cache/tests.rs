use std::collections::BTreeMap;

use openengine_cluster_protocol::{
    EnvironmentVariableName, RuntimeEnvironment, SharedPath, SharedPathScope,
    TargetSharedPathsDiscovery,
};

use super::*;
use crate::native_v2_cli::RunCommand;
use crate::native_v2_contract::RuntimePlan;
use openengine_cluster_protocol::{
    HarnessId, NodeRuntimeBinding, ProviderId, RunTitle, RuntimeLane, SourceBranchId,
    SourceRevisionId,
};
use crate::native_v2_cli::{RunInput, RunSelection};

fn discovery(root: &str) -> TargetSharedPathsDiscovery {
    TargetSharedPathsDiscovery::new(vec![
        SharedPath::new(SharedPathScope::Repository, root, None).expect("path"),
    ])
    .expect("discovery")
}

fn runtime() -> RuntimePlan {
    let lane = RuntimeLane {
        harness: HarnessId::new("codex").expect("harness"),
        provider: ProviderId::new("openai").expect("provider"),
    };
    RuntimePlan::new(
        lane,
        None,
        BTreeMap::from([(
            NodeName::new("verify").expect("node"),
            NodeRuntimeBinding::Agent {
                lane: None,
                model: openengine_cluster_protocol::ModelId::new("gpt-5").expect("model"),
                effort: None,
                harness_config: None,
                context_window: None,
                max_tokens: None,
                session_scope: Default::default(),
                connections: Default::default(),
            },
        )]),
    )
}

fn run() -> RunCommand {
    RunCommand {
        controller: Default::default(),
        target: None,
        cwd: None,
        worktree: None,
        source_connection: None,
        source_forge: None,
        title: RunTitle::new("shared paths").expect("title"),
        selection: RunSelection::Inline {
            graph: crate::native_v2_cli::RunGraph::File(PathBuf::from("graph.json")),
            runtime: crate::native_v2_cli::RunRuntime::Exact(PathBuf::from("runtime.json")),
        },
        environment: None,
        input: RunInput::File("input.json".into()),
        repository: None,
        branch: None::<SourceBranchId>,
        revision: None::<SourceRevisionId>,
        detach: false,
        validate_only: false,
        submission_key: None,
        forward_github_token: false,
        build_cache: BuildCacheMode::Shared,
        cold_nodes: Vec::new(),
        workspace: None,
    }
}

fn name(value: &str) -> EnvironmentVariableName {
    EnvironmentVariableName::new(value).expect("name")
}

#[test]
fn shared_root_composes_only_names_the_operator_left_unset() {
    let mut run = run();
    run.cold_nodes = vec![NodeName::new("verify").expect("node")];
    let mut runtime = runtime();
    let mut environment = Some(RuntimeEnvironment {
        variables: BTreeMap::from([(name("GOCACHE"), "/operator/go".to_owned())]),
        ..RuntimeEnvironment::default()
    });
    apply(
        &run,
        Some(&discovery("/durable/repo")),
        &mut environment,
        &mut runtime,
    )
    .expect("apply");
    let variables = &environment.expect("environment").variables;
    assert_eq!(
        variables.get(&name("CARGO_TARGET_DIR")).map(String::as_str),
        Some("/durable/repo/cargo-target")
    );
    assert_eq!(
        variables.get(&name("GOCACHE")).map(String::as_str),
        Some("/operator/go")
    );
    assert_eq!(
        variables.get(&name("npm_config_cache")).map(String::as_str),
        Some("/durable/repo/npm-cache")
    );
    let admission = runtime.shared_path().expect("admission");
    assert_eq!(admission.tool_names(), vec!["cargo", "npm"]);
    assert_eq!(runtime.cold_nodes().len(), 1);
}

#[test]
fn cold_mode_sets_no_client_variable_and_no_cold_nodes() {
    let mut run = run();
    run.build_cache = BuildCacheMode::Cold;
    run.cold_nodes = vec![NodeName::new("verify").expect("node")];
    let mut runtime = runtime();
    let mut environment = None;
    apply(
        &run,
        Some(&discovery("/durable/repo")),
        &mut environment,
        &mut runtime,
    )
    .expect("apply");
    assert!(environment.is_none());
    assert!(runtime.cold_nodes().is_empty());
    assert_eq!(
        runtime
            .shared_path()
            .and_then(|admission| admission.reason.as_deref()),
        Some("cold")
    );
    assert!(runtime.shared_path().expect("admission").root.is_none());
}

#[test]
fn inside_workspace_is_reported_and_sets_nothing() {
    let mut run = run();
    run.cwd = Some(PathBuf::from("/work/repo"));
    let mut runtime = runtime();
    let mut environment = None;
    apply(
        &run,
        Some(&discovery("/work/repo/.state/shared-paths/repository")),
        &mut environment,
        &mut runtime,
    )
    .expect("apply");
    assert!(environment.is_none());
    assert_eq!(
        runtime
            .shared_path()
            .and_then(|admission| admission.reason.as_deref()),
        Some("inside-workspace")
    );
}

#[test]
fn no_advertised_path_leaves_the_run_unchanged() {
    let mut run = run();
    run.cold_nodes = vec![NodeName::new("verify").expect("node")];
    let mut runtime = runtime();
    let mut environment = None;
    apply(&run, None, &mut environment, &mut runtime).expect("apply");
    assert!(environment.is_none());
    assert!(runtime.shared_path().is_none());
    assert!(runtime.cold_nodes().is_empty());
}

#[test]
fn unknown_cold_node_is_refused() {
    let mut run = run();
    run.cold_nodes = vec![NodeName::new("missing").expect("node")];
    let mut runtime = runtime();
    let mut environment = None;
    assert!(
        apply(
            &run,
            Some(&discovery("/durable/repo")),
            &mut environment,
            &mut runtime
        )
        .is_err()
    );
}
