use std::collections::BTreeMap;

use openengine_cluster_protocol::{
    EnvironmentVariableName, RuntimeEnvironment, SharedPath, SharedPathAdmission, SharedPathScope,
    TargetSharedPathsDiscovery,
};
use openengine_cluster_testkit::assertions::AssertValue;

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

fn retained_submission() -> crate::native_v2_contract::RunSubmission {
    serde_json::from_value(serde_json::json!({
        "title": "resume cache reconciliation",
        "graph": crate::native_v2_candidate::test_support::full_graph(vec![
            crate::native_v2_candidate::test_support::success_node()
        ]),
        "initialInput": null,
        "runtime": {"harness": "codex", "provider": "openai", "nodes": {}},
        "submissionKey": "resume-cache"
    }))
    .assert_value()
}

fn old_cache_variables() -> BTreeMap<EnvironmentVariableName, String> {
    BTreeMap::from([
        (
            name("CARGO_TARGET_DIR"),
            "/old/repository/cargo-target".to_owned(),
        ),
        (name("GOCACHE"), "/old/repository/go-build".to_owned()),
        (
            name("npm_config_cache"),
            "/old/repository/npm-cache".to_owned(),
        ),
    ])
}

#[test]
fn runtime_replacement_reconciles_the_predecessor_admission() {
    let mut submission = retained_submission();
    let old_admission = SharedPathAdmission::shared(
        "/old/repository",
        [
            name("CARGO_TARGET_DIR"),
            name("GOCACHE"),
            name("npm_config_cache"),
        ]
        .into_iter()
        .collect(),
    );
    *submission.runtime.shared_path_mut() = Some(old_admission.clone());
    submission.environment = Some(RuntimeEnvironment {
        variables: old_cache_variables(),
        ..RuntimeEnvironment::default()
    });
    // A uniform/exact replacement does not carry sharedPath or coldNodes metadata.
    *submission.runtime.shared_path_mut() = None;
    let cold_nodes = [NodeName::new("verify").expect("node")]
        .into_iter()
        .collect();

    reconcile_resume(
        &mut submission,
        Some("/new/repository"),
        Some(&old_admission),
        Some(&cold_nodes),
    )
    .expect("reconcile");

    let variables = &submission
        .environment
        .as_ref()
        .expect("environment")
        .variables;
    assert_eq!(
        variables.get(&name("CARGO_TARGET_DIR")).map(String::as_str),
        Some("/new/repository/cargo-target")
    );
    assert_eq!(
        variables.get(&name("GOCACHE")).map(String::as_str),
        Some("/new/repository/go-build")
    );
    assert_eq!(
        variables.get(&name("npm_config_cache")).map(String::as_str),
        Some("/new/repository/npm-cache")
    );
    assert_eq!(
        submission
            .runtime
            .shared_path()
            .and_then(|admission| admission.root.as_deref()),
        Some("/new/repository")
    );
    assert_eq!(submission.runtime.cold_nodes(), &cold_nodes);
}

#[test]
fn unavailable_root_after_replacement_removes_the_old_export() {
    let mut submission = retained_submission();
    let old_admission = SharedPathAdmission::shared(
        "/old/repository",
        [
            name("CARGO_TARGET_DIR"),
            name("GOCACHE"),
            name("npm_config_cache"),
        ]
        .into_iter()
        .collect(),
    );
    submission.environment = Some(RuntimeEnvironment {
        variables: old_cache_variables(),
        ..RuntimeEnvironment::default()
    });
    *submission.runtime.shared_path_mut() = None;

    reconcile_resume(&mut submission, None, Some(&old_admission), None).expect("reconcile");

    let variables = &submission
        .environment
        .as_ref()
        .expect("environment")
        .variables;
    for field in ["CARGO_TARGET_DIR", "GOCACHE", "npm_config_cache"] {
        assert!(!variables.contains_key(&name(field)), "{field}");
    }
    assert_eq!(
        submission
            .runtime
            .shared_path()
            .and_then(|admission| admission.reason.as_deref()),
        Some("unavailable")
    );
}

#[test]
fn same_root_runtime_replacement_restores_admission_and_cold_nodes() {
    let mut submission = retained_submission();
    let old_admission = SharedPathAdmission::shared(
        "/old/repository",
        [
            name("CARGO_TARGET_DIR"),
            name("GOCACHE"),
            name("npm_config_cache"),
        ]
        .into_iter()
        .collect(),
    );
    submission.environment = Some(RuntimeEnvironment {
        variables: old_cache_variables(),
        ..RuntimeEnvironment::default()
    });
    // A replacement runtime starts without sharedPath or coldNodes.
    *submission.runtime.shared_path_mut() = None;
    let cold_nodes = [NodeName::new("verify").expect("node")]
        .into_iter()
        .collect();

    reconcile_resume(
        &mut submission,
        Some("/old/repository"),
        Some(&old_admission),
        Some(&cold_nodes),
    )
    .expect("reconcile");

    assert_eq!(submission.runtime.shared_path(), Some(&old_admission));
    assert_eq!(submission.runtime.cold_nodes(), &cold_nodes);
    assert_eq!(
        submission
            .environment
            .as_ref()
            .expect("environment")
            .variables
            .get(&name("CARGO_TARGET_DIR"))
            .map(String::as_str),
        Some("/old/repository/cargo-target")
    );
}
