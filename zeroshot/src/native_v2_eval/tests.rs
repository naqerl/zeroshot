use std::fs;
use std::io;

use serde_json::{Value, json};
use tempfile::TempDir;

use super::{EvalDocument, EvalError, EvalStore, publish_atomic};
use crate::native_v2_cli::{NativeV2CliCommand, execution::try_execute_native_v2_static};

fn arm(id: &str, head: &str) -> Value {
    json!({
        "id": id,
        "head": head,
        "graph": {
            "profile": "openengine.graph.full/v1",
            "initialInput": {"kind": "record", "fields": {}},
            "policy": {"policy": "policy.native-v2@1", "default": "deny"},
            "root": {
                "kind": "succeed",
                "name": "done",
                "output": {"kind": "null"},
                "bindings": []
            }
        },
        "runtime": {
            "harness": "codex",
            "provider": "openai",
            "size": "medium",
            "nodes": {}
        }
    })
}

fn document(slug: &str) -> EvalDocument {
    serde_json::from_value(json!({
        "schema": "zeroshot.eval/v1",
        "slug": slug,
        "description": format!("{slug} description"),
        "runsPerArm": 2,
        "input": {"task": "repair the fixture"},
        "scoring": {
            "criteria": [{
                "id": "quality",
                "description": "Review quality",
                "weight": 2.0
            }],
            "baseline": "baseline",
            "candidate": "candidate"
        },
        "arms": [
            arm("baseline", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            arm("candidate", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        ]
    }))
    .expect("fixture document")
}

fn temporary_files(root: &std::path::Path) -> Vec<String> {
    fs::read_dir(root)
        .map(|entries| {
            entries
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|name| name.ends_with(".tmp"))
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn loads_two_self_contained_evals() {
    let workspace = TempDir::new().unwrap();
    let store = EvalStore::for_workspace(workspace.path());
    store.create(&document("alpha"), false).unwrap();
    store.create(&document("beta"), false).unwrap();

    let catalog = store.load_all().unwrap();
    assert_eq!(catalog.len(), 2);
    assert_eq!(
        catalog
            .iter()
            .map(|(slug, _)| slug.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "beta"]
    );
    assert_eq!(catalog.get("alpha").unwrap().arms.len(), 2);
    assert_eq!(
        catalog.get("beta").unwrap().input,
        json!({"task": "repair the fixture"})
    );

    assert_eq!(
        store
            .list()
            .unwrap()
            .into_iter()
            .map(|summary| summary.slug)
            .collect::<Vec<_>>(),
        ["alpha", "beta"]
    );
}

#[test]
fn duplicate_slug_is_a_named_error() {
    let workspace = TempDir::new().unwrap();
    let root = workspace.path().join(".zeroshot/evals");
    fs::create_dir_all(&root).unwrap();

    let mut first = document("alpha");
    first.slug = "same".to_owned();
    let mut second = document("beta");
    second.slug = "same".to_owned();
    fs::write(
        root.join("first.json"),
        serde_json::to_vec_pretty(&first).unwrap(),
    )
    .unwrap();
    fs::write(
        root.join("second.json"),
        serde_json::to_vec_pretty(&second).unwrap(),
    )
    .unwrap();

    let error = EvalStore::new(&root).load_all().unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(error, EvalError::DuplicateSlug { ref slug, .. } if slug == "same"),
        "{error:?}"
    );
    assert!(message.contains("duplicate eval slug"), "{message}");
    assert!(message.contains("first.json"), "{message}");
    assert!(message.contains("second.json"), "{message}");
}

#[test]
fn failed_atomic_replace_keeps_the_previous_document() {
    let workspace = TempDir::new().unwrap();
    let store = EvalStore::for_workspace(workspace.path());
    let path = store.create(&document("alpha"), false).unwrap();
    let before = fs::read(&path).unwrap();

    let error = publish_atomic(&path, b"{\n  \"slug\": \"partial\"", true, |temporary| {
        fs::write(temporary, b"{\n  \"slug\": \"partial\"")?;
        Err(io::Error::other("simulated interruption before rename"))
    })
    .unwrap_err();

    assert!(matches!(error, EvalError::Io { .. }), "{error:?}");
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(store.load("alpha").unwrap(), document("alpha"));
    assert!(temporary_files(store.root()).is_empty());
}

#[test]
fn write_once_refuses_then_overwrite_replaces() {
    let workspace = TempDir::new().unwrap();
    let store = EvalStore::for_workspace(workspace.path());
    store.create(&document("alpha"), false).unwrap();
    let before = fs::read(store.root().join("alpha.json")).unwrap();

    let mut replacement = document("alpha");
    replacement.description = Some("replacement".to_owned());
    let error = store.create(&replacement, false).unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(error, EvalError::AlreadyExists { ref slug, .. } if slug == "alpha"),
        "{error:?}"
    );
    assert!(message.contains("already exists"), "{message}");
    assert_eq!(
        fs::read(store.root().join("alpha.json")).unwrap(),
        before,
        "a refused write must leave the existing document untouched"
    );

    store.create(&replacement, true).unwrap();
    assert_eq!(
        store.load("alpha").unwrap().description.as_deref(),
        Some("replacement")
    );
    assert!(temporary_files(store.root()).is_empty());
}

#[test]
fn empty_directory_lists_as_stable_json() {
    let workspace = TempDir::new().unwrap();
    let store = EvalStore::for_workspace(workspace.path());
    assert!(store.list().unwrap().is_empty());
    assert!(store.load_all().unwrap().is_empty());

    let mut output = Vec::new();
    let outcome = try_execute_native_v2_static(
        &NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::List {
            root: store.root().to_path_buf(),
        }),
        &mut output,
    )
    .unwrap()
    .unwrap();
    assert_eq!(outcome, crate::native_v2_cli::CliOutcome::Completed);
    assert_eq!(output, b"[]\n");
}

#[test]
fn rejects_slug_that_does_not_match_the_file_name() {
    let workspace = TempDir::new().unwrap();
    let root = workspace.path().join(".zeroshot/evals");
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("renamed.json"),
        serde_json::to_vec_pretty(&document("alpha")).unwrap(),
    )
    .unwrap();

    let error = EvalStore::new(&root).load_all().unwrap_err();
    assert!(
        matches!(error, EvalError::SlugMismatch { ref slug, .. } if slug == "alpha"),
        "{error:?}"
    );
}

#[test]
fn parses_eval_commands_against_a_workspace() {
    let workspace = TempDir::new().unwrap();
    let root = workspace.path().join(".zeroshot/evals");
    let parse = |values: &[&str]| {
        crate::native_v2_cli::parse_native_v2_args(values.iter().map(std::ffi::OsString::from))
            .unwrap()
    };
    let directory = workspace.path().to_str().unwrap();

    assert_eq!(
        parse(&["eval", "--directory", directory, "list"]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::List { root: root.clone() })
    );
    assert_eq!(
        parse(&["eval", "--directory", directory, "show", "alpha"]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::Show {
            root: root.clone(),
            slug: "alpha".to_owned(),
        })
    );
    assert_eq!(
        parse(&[
            "eval",
            "--directory",
            directory,
            "create",
            "eval.json",
            "--overwrite"
        ]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::Create {
            root: root.clone(),
            file: std::path::PathBuf::from("eval.json"),
            overwrite: true,
        })
    );
    assert_eq!(
        parse(&["eval", "--directory", directory, "clean", "alpha"]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::Clean {
            root: root.clone(),
            slug: "alpha".to_owned(),
        })
    );
    assert_eq!(
        parse(&["eval", "--directory", directory, "run", "alpha"]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::Run(
            crate::native_v2_cli::EvalRunCommand {
                root: root.clone(),
                slug: "alpha".to_owned(),
                target: None,
                restart: false,
                stamp: None,
                retry_failed: false,
            }
        ))
    );
    assert_eq!(
        parse(&[
            "eval",
            "--directory",
            directory,
            "run",
            "alpha",
            "--target",
            "prod"
        ]),
        NativeV2CliCommand::Eval(crate::native_v2_cli::EvalCommand::Run(
            crate::native_v2_cli::EvalRunCommand {
                root,
                slug: "alpha".to_owned(),
                target: Some("prod".to_owned()),
                restart: false,
                stamp: None,
                retry_failed: false,
            }
        ))
    );
}

fn agent_document(slug: &str) -> EvalDocument {
    use crate::native_v2_cli::{BuiltinGraphTemplate, TemplateDelivery};

    let graph = BuiltinGraphTemplate::SingleWorker
        .materialize(TemplateDelivery::None)
        .unwrap();
    let mut nodes = serde_json::Map::new();
    for (name, delivery) in crate::native_v2_admission::executable_runtime_roles(&graph.root) {
        assert!(!delivery, "single-worker binds no delivery worker");
        nodes.insert(
            name.as_str().to_owned(),
            json!({"kind":"agent","model":"gpt-6.1-sol","effort":"high"}),
        );
    }
    let graph = serde_json::to_value(&graph).unwrap();
    let runtime = json!({
        "harness":"codex",
        "provider":"openai",
        "size":"medium",
        "globalAgents":{"postmortem":{"sourceNode":"worker"}},
        "nodes":nodes
    });
    let mut evaluation = document(slug);
    for arm in &mut evaluation.arms {
        arm.graph = serde_json::from_value(graph.clone()).unwrap();
        arm.runtime = serde_json::from_value(runtime.clone()).unwrap();
    }
    evaluation
}

#[test]
fn judge_runtime_clears_an_arm_postmortem_source_the_judge_graph_lacks() {
    use crate::native_v2_cli::{BuiltinGraphTemplate, TemplateDelivery};

    let evaluation = agent_document("alpha");
    assert_eq!(
        evaluation.arms[0]
            .runtime
            .global_agents
            .postmortem
            .source_node
            .as_ref()
            .map(|node| node.as_str()),
        Some("worker"),
        "the fixture reproduces an arm whose postmortem names its own worker"
    );
    let template = BuiltinGraphTemplate::EvalJudge;
    let graph = template.materialize(TemplateDelivery::None).unwrap();
    let runtime = super::config::judge_runtime(&evaluation, template, &graph).unwrap();

    assert_eq!(
        runtime.global_agents.postmortem.source_node, None,
        "the judge runtime must not name a node its own graph lacks"
    );
    assert_eq!(
        runtime
            .nodes
            .keys()
            .map(|name| name.as_str())
            .collect::<Vec<_>>(),
        ["judge"]
    );
}

#[tokio::test]
async fn judge_plan_is_validated_against_the_judge_graph_before_sampling() {
    use crate::native_v2_cli::{BuiltinGraphTemplate, TemplateDelivery};

    let evaluation = agent_document("alpha");
    let template = BuiltinGraphTemplate::EvalJudge;
    let graph = template.materialize(TemplateDelivery::None).unwrap();
    let mut runtime = super::config::judge_runtime(&evaluation, template, &graph).unwrap();
    runtime.nodes.clear();
    let plan = super::config::JudgePlan { graph, runtime };

    let error = super::config::validate_judge_plan(&evaluation, &plan)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message) if message.contains("cannot derive a judge runtime")),
        "{error:?}"
    );
}

#[test]
fn verdicts_reject_unknown_criteria_and_score_duplicates_at_most_once() {
    use super::run::{Verdict, verdicts, weighted_score};

    let evaluation = document("alpha");
    let criteria = &evaluation.scoring.criteria;
    let output = json!({
        "verdicts": [
            {"id": "quality", "pass": true, "reason": "first"},
            {"id": "quality", "pass": false, "reason": "duplicate must not score"},
            {"id": "missing", "pass": false, "reason": "declared only in the eval"}
        ]
    });

    let error = verdicts(&output, criteria).unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message) if message.contains("unknown criterion \"missing\"")),
        "{error:?}"
    );

    let output = json!({
        "verdicts": [
            {"id": "quality", "pass": true, "reason": "first"},
            {"id": "quality", "pass": false, "reason": "duplicate must not score"}
        ]
    });
    let parsed = verdicts(&output, criteria).unwrap();
    assert_eq!(
        parsed,
        [Verdict {
            id: "quality".to_owned(),
            pass: true,
            reason: "first".to_owned(),
        }]
    );
    let recorded = parsed.iter().collect::<Vec<_>>();
    assert_eq!(weighted_score(criteria, &recorded), Some(1.0));

    let output = json!({"verdicts": [{"id": "quality", "pass": false, "reason": "no"}]});
    let parsed = verdicts(&output, criteria).unwrap();
    let recorded = parsed.iter().collect::<Vec<_>>();
    assert_eq!(weighted_score(criteria, &recorded), Some(0.0));
}

fn git(workspace: &std::path::Path, arguments: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .current_dir(workspace)
        .args(arguments)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_AUTHOR_NAME", "Zeroshot")
        .env("GIT_AUTHOR_EMAIL", "eval@zeroshot.invalid")
        .env("GIT_COMMITTER_NAME", "Zeroshot")
        .env("GIT_COMMITTER_EMAIL", "eval@zeroshot.invalid")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {arguments:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[tokio::test]
async fn a_branch_named_arm_is_resolved_once_to_the_same_revision() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("README.md"), "eval fixture\n").unwrap();
    git(workspace.path(), &["add", "README.md"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "eval fixture"],
    );
    git(workspace.path(), &["branch", "candidate"]);
    let expected = git(workspace.path(), &["rev-parse", "candidate^{commit}"]);
    let expected = expected.trim();

    let mut evaluation = document("alpha");
    evaluation.arms[0].head = "candidate".to_owned();
    let source = super::config::pin_arm_source(workspace.path(), &evaluation, &evaluation.arms[0])
        .await
        .unwrap();
    assert_eq!(source.branch, None, "the branch name is never submitted");
    assert_eq!(
        source.revision.as_ref().map(|revision| revision.as_str()),
        Some(expected)
    );
    let first = source.revision.clone();

    git(workspace.path(), &["checkout", "--quiet", "candidate"]);
    fs::write(workspace.path().join("README.md"), "moved\n").unwrap();
    git(workspace.path(), &["add", "README.md"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "move candidate"],
    );
    let moved = super::config::pin_arm_source(workspace.path(), &evaluation, &evaluation.arms[0])
        .await
        .unwrap();
    assert_ne!(
        moved.revision, first,
        "a fresh run resolves the branch again"
    );
    assert_eq!(first, source.revision);
}

#[tokio::test]
async fn an_unresolvable_branch_is_refused_instead_of_sent_as_a_name() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    let mut evaluation = document("alpha");
    evaluation.arms[0].head = "no-such-branch".to_owned();
    let error = super::config::pin_arm_source(workspace.path(), &evaluation, &evaluation.arms[0])
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("cannot resolve head branch \"no-such-branch\"")),
        "{error:?}"
    );
}

#[test]
fn every_sample_of_an_arm_delivers_onto_a_branch_of_its_own() {
    let evaluation = document("alpha");
    let first = super::config::sample_target_branch(&evaluation, "1712345678901", "baseline", 0)
        .expect("a sample branch");
    assert_eq!(first.as_str(), "eval/alpha/baseline/0-1712345678901");
    assert_eq!(
        super::config::sample_target_branch(&evaluation, "1712345678901", "baseline", 0)
            .expect("a sample branch"),
        first,
        "the name is derived, so a resumed stamp reuses the branch its earlier pass created"
    );

    let second =
        super::config::sample_target_branch(&evaluation, "1712345678901", "baseline", 1).unwrap();
    let other_arm =
        super::config::sample_target_branch(&evaluation, "1712345678901", "candidate", 0).unwrap();
    let other_stamp =
        super::config::sample_target_branch(&evaluation, "1712345678999", "baseline", 0).unwrap();
    let branches = [&first, &second, &other_arm, &other_stamp];
    for (index, branch) in branches.iter().enumerate() {
        for other in &branches[index + 1..] {
            assert_ne!(
                branch, other,
                "two samples must never be delivered onto the same branch"
            );
        }
    }
}

#[test]
fn a_stamp_that_cannot_name_a_branch_is_refused_by_name() {
    let evaluation = document("alpha");
    let error =
        super::config::sample_target_branch(&evaluation, "bad stamp", "baseline", 0).unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("bad stamp")
                && message.contains("cannot be a Git branch component")
                && message.contains("--stamp")),
        "{error:?}"
    );
}

/// A slug or arm id is not something `--stamp` can fix, so the refusal has to name it instead of
/// advising a new stamp.
#[test]
fn a_slug_or_arm_that_cannot_name_a_branch_is_refused_by_name() {
    let mut evaluation = document("alpha beta");
    let error = super::config::sample_target_branch(&evaluation, "1712345678901", "baseline", 0)
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("the slug \"alpha beta\"")
                && message.contains("cannot be a Git branch component")
                && !message.contains("--stamp")),
        "{error:?}"
    );

    evaluation.slug = "alpha".to_owned();
    evaluation.arms[0].id = "base line".to_owned();
    let error = super::config::sample_target_branch(&evaluation, "1712345678901", "base line", 0)
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("the arm id \"base line\"")
                && !message.contains("--stamp")),
        "{error:?}"
    );
}

/// Three usable components can still compose a name Git refuses, and a new stamp cannot make a
/// 261-byte name fit, so that refusal names the length instead.
#[test]
fn a_composed_branch_name_that_is_too_long_names_the_length_it_must_fit() {
    let mut evaluation = document(&"a".repeat(120));
    evaluation.arms[0].id = "b".repeat(120);
    let error = super::config::sample_target_branch(
        &evaluation,
        "1712345678901",
        &evaluation.arms[0].id,
        0,
    )
    .unwrap_err();
    let message = match &error {
        EvalError::Invalid(message) => message.clone(),
        other => panic!("{other:?}"),
    };
    // "eval/" + 120-byte slug + "/" + 120-byte arm + "/0-" + 13-byte stamp.
    assert!(
        message.contains("is 262 bytes") && message.contains("255"),
        "{message}"
    );
    assert!(message.contains("shorten"), "{message}");
    assert!(!message.contains("--stamp"), "{message}");
}

/// The workspace of an eval fixture: a checkout whose `origin` is a bare repository beside it.
fn fixture_checkout() -> (TempDir, std::path::PathBuf, std::path::PathBuf) {
    let fixture = TempDir::new().unwrap();
    let checkout = fixture.path().join("checkout");
    let origin = fixture.path().join("origin.git");
    fs::create_dir(&checkout).unwrap();
    git(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    git(
        &checkout,
        &["init", "--quiet", "--bare", origin.to_str().unwrap()],
    );
    git(
        &checkout,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    fs::write(checkout.join("README.md"), "eval fixture\n").unwrap();
    git(&checkout, &["add", "README.md"]);
    git(&checkout, &["commit", "--quiet", "-m", "eval fixture"]);
    (fixture, checkout, origin)
}

fn remote_branches(workspace: &std::path::Path) -> Vec<String> {
    git(workspace, &["ls-remote", "--heads", "origin"])
        .lines()
        .filter_map(|line| line.split_whitespace().nth(1))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn a_sample_branch_is_created_at_the_pinned_revision_and_never_moved() {
    use openengine_cluster_protocol::SourceRevisionId;

    let (_fixture, workspace, _origin) = fixture_checkout();
    let evaluation = document("alpha");
    let pinned = git(&workspace, &["rev-parse", "HEAD^{commit}"]);
    let revision = SourceRevisionId::new(pinned.trim()).unwrap();
    let branch = super::config::sample_target_branch(&evaluation, "stamp", "baseline", 0).unwrap();

    super::config::ensure_sample_branch(&workspace, &evaluation, &branch, &revision)
        .await
        .expect("a fresh sample branch");
    assert_eq!(
        remote_branches(&workspace),
        [format!("refs/heads/{}", branch.as_str())]
    );

    // A resumed stamp, and a sample measured again, reuse the branch they created.
    super::config::ensure_sample_branch(&workspace, &evaluation, &branch, &revision)
        .await
        .expect("an existing sample branch at the pinned revision");
    assert_eq!(remote_branches(&workspace).len(), 1);

    // Work that another measurement delivered onto the branch is never replaced by this one.
    fs::write(workspace.join("delivered.txt"), "another sample\n").unwrap();
    git(&workspace, &["add", "delivered.txt"]);
    git(&workspace, &["commit", "--quiet", "-m", "another sample"]);
    let foreign = git(&workspace, &["rev-parse", "HEAD^{commit}"]);
    git(
        &workspace,
        &[
            "push",
            "--quiet",
            "origin",
            &format!("HEAD:refs/heads/{}", branch.as_str()),
        ],
    );
    let error = super::config::ensure_sample_branch(&workspace, &evaluation, &branch, &revision)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains(foreign.trim())
                && message.contains(revision.as_str())
                && message.contains(&format!("git push origin --delete {}", branch.as_str()))),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_sample_branch_needs_a_readable_origin() {
    use openengine_cluster_protocol::SourceRevisionId;

    let (_fixture, workspace, origin) = fixture_checkout();
    let evaluation = document("alpha");
    let pinned = git(&workspace, &["rev-parse", "HEAD^{commit}"]);
    let revision = SourceRevisionId::new(pinned.trim()).unwrap();
    let branch = super::config::sample_target_branch(&evaluation, "stamp", "baseline", 0).unwrap();

    git(&workspace, &["remote", "remove", "origin"]);
    fs::remove_dir_all(&origin).unwrap();
    let error = super::config::ensure_sample_branch(&workspace, &evaluation, &branch, &revision)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("cannot read origin for sample target branch")
                && message.contains(branch.as_str())),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_refused_push_reports_the_branch_it_could_not_create() {
    use openengine_cluster_protocol::SourceRevisionId;

    let (_fixture, workspace, origin) = fixture_checkout();
    let evaluation = document("alpha");
    let pinned = git(&workspace, &["rev-parse", "HEAD^{commit}"]);
    let revision = SourceRevisionId::new(pinned.trim()).unwrap();
    let branch = super::config::sample_target_branch(&evaluation, "stamp", "baseline", 0).unwrap();

    // A file where the new reference needs a directory makes the remote refuse it, which is how a
    // protected or read-only remote fails, without a hook that only some platforms would run.
    let blocked = origin.join("refs/heads/eval/alpha/baseline");
    fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    fs::write(&blocked, "refused\n").unwrap();

    let error = super::config::ensure_sample_branch(&workspace, &evaluation, &branch, &revision)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("cannot create sample target branch")
                && message.contains(branch.as_str())
                && message.contains("on origin")),
        "{error:?}"
    );
}

fn stage<'a>(arm: &'a str, sample: u32, stage: super::run::RunStage) -> super::run::StageId<'a> {
    super::run::StageId { arm, sample, stage }
}

fn pin(target: &str, revision: &str, runs_per_arm: u32) -> super::run::StampPin {
    super::run::StampPin {
        document_sha256: "sha".to_owned(),
        target: target.to_owned(),
        judge: None,
        runs_per_arm,
        arms: vec![super::run::StampArm {
            id: "arm-0".to_owned(),
            revision: revision.to_owned(),
        }],
    }
}

#[test]
fn resume_journal_records_each_stage_attempt_and_its_outcome() {
    let stamp = TempDir::new().unwrap();
    let at = std::time::SystemTime::now();
    let mut journal = super::run::ResumeJournal::new(pin("prod", "abc", 1));

    assert_eq!(journal.recorded("arm-0", 0), None);
    assert_eq!(journal.attempt("arm-0", 0, super::run::RunStage::Sample), 0);
    assert_eq!(
        journal.claim(stage("arm-0", 0, super::run::RunStage::Sample), "run-1", at),
        1
    );
    journal.save(stamp.path()).unwrap();

    let mut loaded = super::run::ResumeJournal::load(stamp.path())
        .unwrap()
        .unwrap();
    assert_eq!(loaded, journal);
    assert_eq!(
        loaded.recorded("arm-0", 0),
        Some((super::run::RunStage::Sample, "run-1"))
    );
    loaded.settle("arm-0", 0, at);
    assert!(!loaded.samples[0].failed);
    assert_eq!(
        loaded.claim(stage("arm-0", 0, super::run::RunStage::Judge), "run-2", at),
        1,
        "a sample's judge stage keeps its own attempt count"
    );
    assert_eq!(
        loaded.claim(stage("arm-0", 0, super::run::RunStage::Judge), "run-3", at),
        2,
        "each retry of one stage is counted"
    );
    loaded.fail("arm-0", 0, at);
    assert!(loaded.samples[0].failed);
    assert_eq!(loaded.samples.len(), 1, "one sample has one journal entry");
    loaded.save(stamp.path()).unwrap();
    let reloaded = super::run::ResumeJournal::load(stamp.path())
        .unwrap()
        .unwrap();
    assert_eq!(reloaded.samples[0].run_id, "run-3");
    assert!(reloaded.samples[0].failed);
}

#[test]
fn resume_journal_keeps_retired_stage_attempts_when_a_retry_moves_back() {
    use super::run::{ResumeJournal, RunStage};

    let stamp = TempDir::new().unwrap();
    let at = std::time::SystemTime::now();
    let mut journal = ResumeJournal::new(pin("prod", "abc", 1));
    assert_eq!(
        journal.claim(stage("arm-0", 0, RunStage::Sample), "run-1", at),
        1
    );
    assert_eq!(
        journal.claim(stage("arm-0", 0, RunStage::Judge), "run-2", at),
        1
    );
    assert_eq!(
        journal.claim(stage("arm-0", 0, RunStage::Judge), "run-3", at),
        2
    );
    assert_eq!(
        journal.attempt("arm-0", 0, RunStage::Sample),
        1,
        "moving to the judge keeps the sample attempt"
    );
    assert_eq!(
        journal.claim(stage("arm-0", 0, RunStage::Sample), "run-4", at),
        2,
        "a sample retried after its judge is a fresh attempt, not attempt one again"
    );
    assert_eq!(
        journal.attempt("arm-0", 0, RunStage::Judge),
        2,
        "moving back to the sample keeps the judge attempt for its own retry"
    );
    journal.retire("arm-0", 0, RunStage::Sample);
    journal.save(stamp.path()).unwrap();
    let mut loaded = ResumeJournal::load(stamp.path()).unwrap().unwrap();
    assert_eq!(
        loaded.retired("arm-0", 0),
        Some(RunStage::Sample),
        "a retirement survives until the replacement stage is claimed"
    );
    assert_eq!(
        loaded.claim(stage("arm-0", 0, RunStage::Sample), "run-5", at),
        3
    );
    assert_eq!(
        loaded.retired("arm-0", 0),
        None,
        "claiming the replacement clears the retirement marker"
    );
}

#[test]
fn stamp_pin_names_the_first_fact_that_no_longer_matches() {
    let pinned = pin("prod", "abc", 1);
    assert_eq!(pinned.difference(&pin("prod", "abc", 1)), None);
    assert_eq!(
        pin("prod", "abc", 1).difference(&pin("prod", "def", 1)),
        Some("arm \"arm-0\" moved from abc to def".to_owned())
    );
    let no_arms = super::run::StampPin {
        arms: Vec::new(),
        ..pin("prod", "abc", 1)
    };
    assert_eq!(
        pinned.difference(&no_arms),
        Some("arm \"arm-0\" was removed".to_owned())
    );
    assert_eq!(
        no_arms.difference(&super::run::StampPin {
            arms: vec![super::run::StampArm {
                id: "arm-1".to_owned(),
                revision: "abc".to_owned(),
            }],
            ..pin("prod", "abc", 1)
        }),
        Some("arm \"arm-1\" was added".to_owned())
    );
    assert_eq!(
        pinned.difference(&pin("staging", "abc", 1)),
        Some("target moved from \"prod\" to \"staging\"".to_owned())
    );
    assert_eq!(
        pinned.difference(&pin("prod", "abc", 2)),
        Some("runsPerArm moved from 1 to 2".to_owned())
    );
    assert_eq!(
        pinned.difference(&super::run::StampPin {
            judge: Some("eval-judge".to_owned()),
            ..pin("prod", "abc", 1)
        }),
        Some("judge moved from None to Some(\"eval-judge\")".to_owned())
    );
    assert!(
        pinned
            .difference(&super::run::StampPin {
                document_sha256: "sha2".to_owned(),
                ..pin("prod", "abc", 1)
            })
            .is_some_and(|message| message.starts_with("the eval document changed from sha"))
    );
}

#[test]
fn write_json_checked_reuses_identical_bytes_and_refuses_changed_ones() {
    let stamp = TempDir::new().unwrap();
    let destination = stamp.path().join("input.json");
    let value = json!({"task": "repair"});
    super::run::write_json_checked(&destination, &value).unwrap();
    let published = fs::read(&destination).unwrap();
    super::run::write_json_checked(&destination, &value).unwrap();
    assert_eq!(fs::read(&destination).unwrap(), published);

    let error =
        super::run::write_json_checked(&destination, &json!({"task": "other"})).unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("does not match the evidence this run would write")),
        "{error:?}"
    );
    assert_eq!(
        fs::read(&destination).unwrap(),
        published,
        "a refused rewrite never replaces the recorded evidence"
    );
}

#[test]
fn retire_result_keeps_the_failed_attempt_beside_the_canonical_result() {
    let stamp = TempDir::new().unwrap();
    let result = stamp.path().join("result.json");
    fs::write(&result, b"{\"status\":\"failed\"}").unwrap();
    super::run::retire_result(&result, 3).unwrap();
    assert!(!result.exists());
    assert_eq!(
        fs::read(stamp.path().join("result.failed-3.json")).unwrap(),
        b"{\"status\":\"failed\"}"
    );
}

/// The fixture document with a judge and the given criteria, so its samples can be scored.
fn judged_document(slug: &str, runs_per_arm: u32, criteria: Value) -> EvalDocument {
    serde_json::from_value(json!({
        "schema": "zeroshot.eval/v1",
        "slug": slug,
        "description": format!("{slug} description"),
        "runsPerArm": runs_per_arm,
        "input": {"task": "repair the fixture"},
        "judge": {"template": "eval-judge"},
        "scoring": {
            "criteria": criteria,
            "baseline": "baseline",
            "candidate": "candidate"
        },
        "arms": [
            arm("baseline", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            arm("candidate", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        ]
    }))
    .expect("judged fixture document")
}

/// One sample a fixture records: which arm and sample, and what it settled with.
struct RecordedSample<'a> {
    arm: &'a str,
    sample: u32,
    result: super::run::SampleResult,
    verdicts: &'a [(&'a str, bool)],
}

/// One sample's recorded evidence, published exactly as a pass leaves it on disk.
fn record_sample(stamp: &std::path::Path, recorded: RecordedSample<'_>) {
    let RecordedSample {
        arm,
        sample,
        result,
        verdicts,
    } = recorded;
    use super::config::ArmSource;
    use super::run::{
        JUDGE_DIRECTORY, JUDGE_RESULT_ARTIFACT, JudgeResult, RESULT_ARTIFACT, SOURCE_ARTIFACT,
        SampleStatus, Verdict, sample_directory, write_json,
    };

    let directory = sample_directory(stamp, arm, sample);
    fs::create_dir_all(directory.join(JUDGE_DIRECTORY)).unwrap();
    write_json(
        &directory.join(SOURCE_ARTIFACT),
        &ArmSource {
            branch: None,
            revision: None,
            target_branch: None,
        },
    )
    .unwrap();
    write_json(&directory.join(RESULT_ARTIFACT), &result).unwrap();
    let judge = JudgeResult {
        run_id: format!("judge-{arm}-{sample}"),
        status: SampleStatus::Succeeded,
        verdicts: verdicts
            .iter()
            .map(|(id, pass)| Verdict {
                id: (*id).to_owned(),
                pass: *pass,
                reason: String::new(),
            })
            .collect(),
        reason: None,
    };
    write_json(
        &directory.join(JUDGE_DIRECTORY).join(JUDGE_RESULT_ARTIFACT),
        &judge,
    )
    .unwrap();
}

/// A succeeded sample whose status reported this much time and usage.
fn succeeded(
    run_id: &str,
    duration_ms: Option<u64>,
    usage: Option<openengine_cluster_protocol::TokenUsage>,
) -> super::run::SampleResult {
    super::run::SampleResult {
        run_id: run_id.to_owned(),
        status: super::run::SampleStatus::Succeeded,
        output: Some(json!({"patch": "diff --git a/x b/x"})),
        reason: None,
        duration_ms,
        usage,
    }
}

/// Run-wide usage with only the counters this fixture needs.
fn usage(input_tokens: u64, output_tokens: u64) -> openengine_cluster_protocol::TokenUsage {
    use openengine_cluster_protocol::{TokenCount, TokenUsage};

    TokenUsage {
        input_tokens: TokenCount::new(input_tokens).unwrap(),
        output_tokens: TokenCount::new(output_tokens).unwrap(),
        cache_read_input_tokens: None,
        cache_creation_input_tokens: None,
        complete: true,
    }
}

/// Reduce a stamp's recorded evidence the way both a live and a resumed pass do.
fn reduce(document: &EvalDocument, stamp: &std::path::Path) -> super::run::RunSummary {
    reduce_priced(document, stamp, None)
}

/// Reduce a stamp's recorded evidence at the prices the stamp recorded.
fn reduce_priced(
    document: &EvalDocument,
    stamp: &std::path::Path,
    pricing: Option<&super::pricing::PricingSnapshot>,
) -> super::run::RunSummary {
    let (samples, complete) = super::run::summary_from_evidence(document, stamp).unwrap();
    assert!(complete, "every declared sample recorded terminal evidence");
    super::run::summarize(
        super::run::SummaryRequest {
            document,
            stamp: "stamp",
            target: "prod",
            pricing,
        },
        samples,
    )
}

fn close(actual: Option<f64>, expected: f64) {
    let actual = actual.expect("a reported value");
    assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
}

#[test]
fn quality_is_the_mean_of_each_sample_pass_rate() {
    let evaluation = judged_document(
        "alpha",
        2,
        json!([
            {"id": "quality", "description": "Review quality", "weight": 2.0},
            {"id": "tests", "description": "Tests included", "weight": 1.0}
        ]),
    );
    let stamp = TempDir::new().unwrap();
    let recorded_usage = usage(100, 20);
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 0,
            result: succeeded("run-b0", Some(10_000), Some(recorded_usage.clone())),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 1,
            result: succeeded("run-b1", Some(20_000), Some(recorded_usage.clone())),
            verdicts: &[("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 0,
            result: succeeded("run-c0", Some(10_000), Some(recorded_usage.clone())),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 1,
            result: succeeded("run-c1", Some(20_000), Some(recorded_usage)),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );

    let summary = reduce(&evaluation, stamp.path());
    let baseline = &summary.arms[0];
    // Sample 0 passed every criterion; sample 1 omitted the weight-2 criterion, so it scores the
    // weight it did pass. Averaging the two samples gives 2/3, which pooling every verdict into one
    // weighted score would have reported as a perfect 1.00.
    assert_eq!(summary.samples[1].score, Some(1.0 / 3.0));
    close(baseline.score, 2.0 / 3.0);
    assert_eq!(
        baseline.score_median, baseline.score,
        "two measured samples make the median the mean"
    );
    assert_eq!(baseline.measured, 2);
    assert_eq!(baseline.duration_ms_mean, Some(15_000.0));
    assert_eq!(baseline.duration_ms_median, Some(15_000.0));
    assert_eq!(baseline.samples, 2);
    assert_eq!(baseline.succeeded, 2);
    assert_eq!(
        baseline.verdicts, 3,
        "raw counts still describe every verdict"
    );
    assert_eq!(summary.arms[1].score, Some(1.0));
    assert_eq!(summary.samples[0].usage, Some(usage(100, 20)));
    assert_eq!(summary.baseline.as_deref(), Some("baseline"));
}

#[test]
fn a_missing_criterion_scores_as_not_passed() {
    let evaluation = judged_document(
        "alpha",
        2,
        json!([
            {"id": "quality", "weight": 1.0},
            {"id": "tests", "weight": 3.0}
        ]),
    );
    let stamp = TempDir::new().unwrap();
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 0,
            result: succeeded("run-b0", None, None),
            verdicts: &[("quality", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 1,
            result: succeeded("run-b1", None, None),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 0,
            result: succeeded("run-c0", None, None),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 1,
            result: succeeded("run-c1", None, None),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );

    let summary = reduce(&evaluation, stamp.path());
    assert_eq!(
        summary.samples[0].score,
        Some(0.25),
        "only the weight-1 criterion passed, and the weight-3 one counts as not passed"
    );
    close(summary.arms[0].score, (0.25 + 1.0) / 2.0);
    assert_eq!(
        summary.arms[0].measured, 0,
        "a sample that recorded no time is not measured"
    );
    assert_eq!(summary.arms[0].duration_ms_mean, None);
    assert_eq!(summary.arms[0].duration_ms_median, None);
}

#[test]
fn the_report_shows_each_sample_and_explains_every_missing_measurement() {
    let evaluation = judged_document(
        "alpha",
        2,
        json!([
            {"id": "quality", "weight": 1.0},
            {"id": "tests", "weight": 1.0}
        ]),
    );
    let stamp = TempDir::new().unwrap();
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 0,
            result: succeeded("run-b0", None, None),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 1,
            result: succeeded("run-b1", None, None),
            verdicts: &[("quality", true), ("tests", false)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 0,
            result: succeeded("run-c0", Some(10_000), Some(usage(10, 1))),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 1,
            result: succeeded("run-c1", Some(20_000), Some(usage(10, 1))),
            verdicts: &[("quality", true), ("tests", true)],
        },
    );

    let summary = reduce(&evaluation, stamp.path());
    let report = super::run::report(&summary);
    assert!(report.contains("## Samples"), "{report}");
    assert!(
        report.contains("| baseline | 0 | succeeded | 2/2 | 1.00 | n/a | n/a | n/a |"),
        "{report}"
    );
    assert!(
        report.contains("| baseline | 1 | succeeded | 1/2 | 0.50 | n/a | n/a | n/a |"),
        "{report}"
    );
    assert!(
        report.contains("has no sample with both quality and time, so its time is unmeasured"),
        "{report}"
    );
    assert!(report.contains("so its median equals its mean"), "{report}");
    assert!(
        !report.contains("Quality | Quality (median) | Score"),
        "{report}"
    );
}

#[test]
fn the_report_names_the_branch_each_sample_delivered_to() {
    use super::config::ArmSource;
    use super::run::{SOURCE_ARTIFACT, sample_directory, write_json};
    use openengine_cluster_protocol::SourceRevisionId;

    let evaluation = judged_document("alpha", 1, json!([{"id": "quality", "weight": 1.0}]));
    let stamp = TempDir::new().unwrap();
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 0,
            result: succeeded("run-b0", None, None),
            verdicts: &[("quality", true)],
        },
    );
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 0,
            result: succeeded("run-c0", None, None),
            verdicts: &[("quality", true)],
        },
    );
    // The branch is recorded evidence of where the work was delivered, so the report reads it from
    // the sample's source rather than deriving it again from the document.
    let branch = super::config::sample_target_branch(&evaluation, "stamp", "baseline", 0).unwrap();
    let source = sample_directory(stamp.path(), "baseline", 0).join(SOURCE_ARTIFACT);
    std::fs::remove_file(&source).unwrap();
    write_json(
        &source,
        &ArmSource {
            branch: None,
            revision: Some(SourceRevisionId::new("a".repeat(40)).unwrap()),
            target_branch: Some(branch.clone()),
        },
    )
    .unwrap();

    let report = super::run::report(&reduce(&evaluation, stamp.path()));
    assert!(
        report.contains(&format!(
            "| baseline | 0 | succeeded | 1/1 | 1.00 | n/a | n/a | {} |",
            branch.as_str()
        )),
        "{report}"
    );
    assert!(
        report.contains("Target branch"),
        "the column is named so a reader knows what the value is: {report}"
    );
    // `summary.json` is the artifact the operator greps for the branches to clean up, so the
    // aggregate carries the branch itself rather than only the source record it came from.
    let summary = serde_json::to_value(reduce(&evaluation, stamp.path())).unwrap();
    assert_eq!(
        summary["samples"][0]["targetBranch"],
        json!(branch.as_str())
    );
    assert!(
        summary["samples"][1].get("targetBranch").is_none(),
        "a sample that recorded no branch carries none rather than a placeholder"
    );
}

#[test]
fn the_median_of_an_even_measured_population_averages_the_two_middle_values() {
    let evaluation = judged_document("alpha", 4, json!([{"id": "quality", "weight": 1.0}]));
    let durations = [10_000_u64, 20_000, 60_000, 100_000];
    let samples = durations
        .iter()
        .enumerate()
        .map(|(index, duration)| super::run::SampleSummary {
            arm: "baseline".to_owned(),
            sample: index as u32,
            run_id: format!("run-{index}"),
            source: super::config::ArmSource {
                branch: None,
                revision: None,
                target_branch: None,
            },
            target_branch: None,
            delivery: None,
            status: super::run::SampleStatus::Succeeded,
            reason: None,
            verdicts: Vec::new(),
            score: Some(1.0),
            duration_ms: Some(*duration),
            cost_usd: None,
            usage: None,
        })
        .collect::<Vec<_>>();

    let summary = super::run::summarize(
        super::run::SummaryRequest {
            document: &evaluation,
            stamp: "stamp",
            target: "prod",
            pricing: None,
        },
        samples,
    );
    let baseline = &summary.arms[0];
    assert_eq!(baseline.measured, 4);
    assert_eq!(baseline.duration_ms_mean, Some(47_500.0));
    assert_eq!(
        baseline.duration_ms_median,
        Some(40_000.0),
        "an even count takes the mean of the two middle values"
    );
    assert_eq!(baseline.score, Some(1.0));
    let report = super::run::report(&summary);
    assert!(
        !report.contains("median equals its mean"),
        "four measured samples are not few: {report}"
    );
}

#[test]
fn the_journal_records_the_time_a_stage_took_and_keeps_the_first_settlement() {
    use std::time::Duration;

    use super::run::{ResumeJournal, RunStage};

    let claimed = std::time::SystemTime::now();
    let mut journal = ResumeJournal::new(pin("prod", "abc", 1));
    journal.claim(stage("arm-0", 0, RunStage::Sample), "run-1", claimed);
    assert_eq!(
        journal.elapsed_ms("arm-0", 0),
        None,
        "a claimed stage has not settled yet"
    );
    journal.settle("arm-0", 0, claimed + Duration::from_secs(5));
    assert_eq!(journal.elapsed_ms("arm-0", 0), Some(5_000));
    journal.settle("arm-0", 0, claimed + Duration::from_secs(9));
    assert_eq!(
        journal.elapsed_ms("arm-0", 0),
        Some(5_000),
        "a later pass cannot move the settlement an earlier one observed"
    );
    assert_eq!(
        journal.elapsed_ms("arm-0", 1),
        None,
        "an unclaimed sample has no duration"
    );
    journal.claim(
        stage("arm-0", 0, RunStage::Sample),
        "run-2",
        claimed + Duration::from_secs(10),
    );
    assert_eq!(
        journal.elapsed_ms("arm-0", 0),
        None,
        "a retried stage is measured again instead of inheriting the retired attempt"
    );
    journal.settle("arm-0", 0, claimed + Duration::from_secs(12));
    assert_eq!(journal.elapsed_ms("arm-0", 0), Some(2_000));
}

/// A judged eval whose arms run one agent, so each arm names the model its samples ran.
fn priced_document(slug: &str, runs_per_arm: u32, pricing: Option<Value>) -> EvalDocument {
    let mut evaluation = agent_document(slug);
    evaluation.runs_per_arm = runs_per_arm;
    evaluation.judge = Some(serde_json::from_value(json!({"template": "eval-judge"})).unwrap());
    evaluation.scoring.criteria = serde_json::from_value(json!([{
        "id": "quality",
        "description": "Review quality",
        "weight": 1.0
    }]))
    .unwrap();
    evaluation.scoring.pricing =
        pricing.map(|models| serde_json::from_value(json!({ "models": models })).unwrap());
    evaluation
}

/// The prices one stamp recorded for the fixture model.
fn fixture_prices(input: f64, output: f64) -> super::pricing::PricingSnapshot {
    serde_json::from_value(json!({
        "fetchedAt": 1_700_000_000_000_u64,
        "models": {"acme/one": {"input": input, "output": output}}
    }))
    .expect("fixture prices")
}

/// Record one passing sample of every arm at the given durations.
fn record_samples(
    stamp: &std::path::Path,
    arms: &[(&str, &[u64])],
    usage: impl Fn() -> Option<openengine_cluster_protocol::TokenUsage>,
) {
    for (arm, durations) in arms {
        for (index, duration) in durations.iter().enumerate() {
            record_sample(
                stamp,
                RecordedSample {
                    arm,
                    sample: index as u32,
                    result: succeeded(&format!("run-{arm}-{index}"), Some(*duration), usage()),
                    verdicts: &[("quality", true)],
                },
            );
        }
    }
}

#[test]
fn cost_and_efficiency_normalize_against_the_baseline() {
    let evaluation = priced_document("alpha", 3, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    // 10_000 input tokens cost $0.10 at $10 per million, so both arms spend the same money and the
    // candidate's gain comes from finishing sooner.
    record_samples(
        stamp.path(),
        &[
            ("baseline", &[10_000, 20_000, 60_000]),
            ("candidate", &[10_000, 20_000, 20_000]),
        ],
        || Some(usage(10_000, 0)),
    );

    let prices = fixture_prices(10.0, 20.0);
    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    let baseline = &summary.arms[0];
    let candidate = &summary.arms[1];

    assert_eq!(baseline.priced, 3);
    assert_eq!(baseline.model.as_deref(), Some("gpt-6.1-sol"));
    close(baseline.cost_usd_mean, 0.1);
    close(baseline.cost_usd_median, 0.1);
    close(baseline.efficiency_mean, 1.0);
    close(baseline.efficiency_median, 1.0);

    close(candidate.cost_usd_mean, 0.1);
    // Mean time falls from 30 s to 50/3 s, so quality per unit of time rises by the square root of
    // that ratio while quality and cost stay level.
    close(candidate.efficiency_mean, (30.0_f64 / (50.0 / 3.0)).sqrt());
    close(candidate.efficiency_median, 1.0);

    let report = super::run::report(&summary);
    assert!(
        report.contains(
            "| baseline | 3 | 3 | 3 | 3 | 30.0 | 20.0 | 0.1000 | 0.1000 | 10000 | 10000 |"
        ),
        "{report}"
    );
    assert!(report.contains("| candidate | 1.34 | 1.00 |"), "{report}");
    assert!(report.contains("| baseline | 1.00 | 1.00 |"), "{report}");
}

#[test]
fn an_unpriced_model_leaves_cost_and_efficiency_unmeasured() {
    let evaluation = priced_document("alpha", 3, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[
            ("baseline", &[10_000, 20_000, 30_000]),
            ("candidate", &[10_000, 20_000, 30_000]),
        ],
        || Some(usage(10_000, 0)),
    );

    // The catalog priced a reference this eval never names, so nothing it measured has a price.
    let prices: super::pricing::PricingSnapshot = serde_json::from_value(json!({
        "fetchedAt": 1,
        "models": {"acme/other": {"input": 1.0, "output": 1.0}}
    }))
    .unwrap();
    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    let baseline = &summary.arms[0];

    assert_eq!(baseline.priced, 0);
    assert_eq!(baseline.cost_usd_mean, None);
    assert_eq!(baseline.efficiency_mean, None);
    // Usage is measured, not priced: the model has no price, but its tokens were still reported.
    assert_eq!(baseline.tokens, 3);
    close(baseline.tokens_mean, 10_000.0);
    close(baseline.duration_ms_mean, 20_000.0);
    let report = super::run::report(&summary);
    assert!(
        report.contains("uses model `gpt-6.1-sol`, which the recorded prices do not cover"),
        "{report}"
    );
    assert!(
        report.contains("| baseline | 3 | 3 | 0 | 3 | 20.0 | 20.0 | n/a | n/a | 10000 | 10000 |"),
        "{report}"
    );
}

#[test]
fn a_sample_whose_usage_is_incomplete_is_not_priced() {
    let evaluation = priced_document("alpha", 2, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000, 20_000]), ("candidate", &[10_000])],
        || Some(usage(10_000, 0)),
    );
    // A partial total would understate the sample, so it is reported as unknown instead.
    let mut partial = usage(10_000, 0);
    partial.complete = false;
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 1,
            result: succeeded("run-candidate-1", Some(20_000), Some(partial)),
            verdicts: &[("quality", true)],
        },
    );

    let prices = fixture_prices(10.0, 20.0);
    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    let candidate = &summary.arms[1];
    assert_eq!(candidate.priced, 1);
    assert_eq!(candidate.measured, 2);
    close(candidate.cost_usd_mean, 0.1);
    // One of the two measured samples reported complete usage, so tokens describe only that one.
    assert_eq!(candidate.tokens, 1);
    close(candidate.tokens_mean, 10_000.0);
    let report = super::run::report(&summary);
    assert!(
        report.contains("averages cost over 1 of its 2 measured samples"),
        "{report}"
    );
    assert!(
        report.contains("sums tokens over 1 of its 2 measured samples because the rest recorded"),
        "{report}"
    );
}

#[test]
fn cost_prices_every_counter_the_catalog_states() {
    let mut prices = fixture_prices(10.0, 20.0);
    prices.models.get_mut("acme/one").unwrap().cache_read = Some(2.0);

    close(prices.cost("acme/one", &usage(1_000_000, 0)), 10.0);
    close(prices.cost("acme/one", &usage(0, 1_000_000)), 20.0);

    let mut cached = usage(0, 0);
    cached.cache_read_input_tokens =
        Some(openengine_cluster_protocol::TokenCount::new(1_000_000).unwrap());
    close(prices.cost("acme/one", &cached), 2.0);
    // A cache counter the catalog does not price is unknown, not free, unless the provider
    // reported zero of those tokens.
    cached.cache_read_input_tokens = Some(openengine_cluster_protocol::TokenCount::new(0).unwrap());
    close(prices.cost("acme/one", &cached), 0.0);
    prices.models.get_mut("acme/one").unwrap().cache_read = None;
    cached.cache_read_input_tokens =
        Some(openengine_cluster_protocol::TokenCount::new(1_000_000).unwrap());
    assert_eq!(prices.cost("acme/one", &cached), None);

    let mut partial = usage(1_000_000, 0);
    partial.complete = false;
    assert_eq!(prices.cost("acme/one", &partial), None);
    assert_eq!(prices.cost("acme/unpriced", &usage(1_000_000, 0)), None);
}

#[test]
fn a_catalog_entry_that_cannot_be_priced_is_left_out() {
    use std::collections::BTreeMap;

    let models = BTreeMap::from([
        ("one".to_owned(), "acme/one".to_owned()),
        ("two".to_owned(), "acme/two".to_owned()),
        ("three".to_owned(), "acme/three".to_owned()),
        ("absent".to_owned(), "acme/absent".to_owned()),
    ]);
    // models.dev groups its entries by provider and then by model identifier.
    let body = json!({
        "acme": {
            "name": "Acme",
            "models": {
                "one": {"cost": {"input": 1.0, "output": 2.0, "cache_read": 0.5, "cache_write": 0.25}},
                "two": {"name": "Two", "cost": {"output": 2.0}},
                "three": "not an entry"
            }
        },
        "elsewhere": {"models": {"one": {"cost": {"input": 9.0, "output": 9.0}}}}
    })
    .to_string();

    let priced = super::pricing::parse_catalog(body.as_bytes(), &models).unwrap();
    assert_eq!(
        priced.keys().map(String::as_str).collect::<Vec<_>>(),
        ["acme/one"],
        "one unreadable entry cannot spoil the entry beside it"
    );
    assert_eq!(priced["acme/one"].cache_write, Some(0.25));
}

#[test]
fn pricing_references_and_efficiency_weights_are_validated() {
    use std::collections::BTreeMap;

    let mut evaluation = document("alpha");
    evaluation.scoring.pricing = Some(super::EvalPricing {
        source: None,
        models: BTreeMap::from([("gpt-6.1-sol".to_owned(), "not-a-reference".to_owned())]),
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("must be a \"<provider>/<model>\" catalog reference")),
        "{error:?}"
    );

    // An override replaces the catalog this crate knows, so it must be a URL that can be fetched.
    assert_eq!(
        super::EvalPricing::default().source(),
        super::pricing::PRICING_SOURCE
    );
    let mut evaluation = document("alpha");
    evaluation.scoring.pricing = Some(super::EvalPricing {
        source: Some("https://mirror.example/api.json".to_owned()),
        models: BTreeMap::from([("gpt-6.1-sol".to_owned(), "acme/one".to_owned())]),
    });
    evaluation.validate().unwrap();
    assert_eq!(
        evaluation
            .scoring
            .pricing
            .as_ref()
            .map(super::EvalPricing::source),
        Some("https://mirror.example/api.json")
    );

    let mut evaluation = document("alpha");
    evaluation.scoring.pricing = Some(super::EvalPricing {
        source: Some("http://mirror.example/api.json".to_owned()),
        models: BTreeMap::new(),
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("must be an https URL")),
        "{error:?}"
    );

    let mut evaluation = document("alpha");
    evaluation.scoring.pricing = Some(super::EvalPricing {
        source: Some("  ".to_owned()),
        models: BTreeMap::new(),
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("pricing source must not be empty")),
        "{error:?}"
    );

    let mut evaluation = document("alpha");
    evaluation.scoring.pricing = Some(super::EvalPricing {
        source: Some(" https://mirror.example/api.json".to_owned()),
        models: BTreeMap::new(),
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("must not have surrounding whitespace")),
        "{error:?}"
    );

    let mut evaluation = document("alpha");
    evaluation.scoring.efficiency = Some(super::EvalEfficiency {
        time: 0.0,
        cost: 0.0,
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("must weight time or cost")),
        "{error:?}"
    );

    let mut evaluation = document("alpha");
    evaluation.scoring.efficiency = Some(super::EvalEfficiency {
        time: -1.0,
        cost: 0.5,
    });
    let error = evaluation.validate().unwrap_err();
    assert!(
        matches!(&error, EvalError::Invalid(message)
            if message.contains("must be finite and not negative")),
        "{error:?}"
    );
}

#[test]
fn the_report_names_the_prices_mapping_and_definitions_it_used() {
    let evaluation = priced_document("alpha", 1, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000]), ("candidate", &[10_000])],
        || Some(usage(10_000, 0)),
    );

    let summary = reduce_priced(&evaluation, stamp.path(), Some(&fixture_prices(10.0, 20.0)));
    let report = super::run::report(&summary);
    for expected in [
        "- Prices: `https://models.dev/api.json` fetched at 1700000000000 (Unix epoch milliseconds)",
        "- Mapped models: `gpt-6.1-sol` → `acme/one`",
        "- Efficiency: quality / (time^0.5 * cost^0.5) against the baseline",
        "## Definitions",
        "- Quality (Q): a sample's weighted pass rate",
        "- Time (T): seconds from claiming a sample's run",
        "- Cost (C): US dollars for a sample's run-wide provider usage",
        "- Efficiency (Eff): an arm's quality divided by its time and cost ratios",
        "- Tokens: the input, output, cache-read and cache-write tokens a sample's run reported",
        "## Counts",
        "| baseline | 1 | 1 | 1 | 1 | 10.0 | 10.0 | 0.1000 | 0.1000 | 10000 | 10000 |",
    ] {
        assert!(
            report.contains(expected),
            "missing {expected:?} in {report}"
        );
    }
}

#[test]
fn a_catalog_grouped_by_provider_prices_the_model_the_eval_maps() {
    use std::collections::BTreeMap;

    let models = BTreeMap::from([("gpt-6.1-sol".to_owned(), "acme/one".to_owned())]);
    let body = json!({
        "acme": {"models": {"one": {"cost": {"input": 10.0, "output": 20.0}}}}
    })
    .to_string();
    let priced = super::pricing::parse_catalog(body.as_bytes(), &models).unwrap();
    assert_eq!(
        priced.keys().map(String::as_str).collect::<Vec<_>>(),
        ["acme/one"]
    );

    let prices = super::pricing::PricingSnapshot {
        source: "https://mirror.example/api.json".to_owned(),
        fetched_at: 1,
        models: priced,
    };
    let evaluation = priced_document("alpha", 1, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000]), ("candidate", &[10_000])],
        || Some(usage(10_000, 0)),
    );

    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    close(summary.arms[0].cost_usd_mean, 0.1);
    let report = super::run::report(&summary);
    assert!(
        report.contains("- Prices: `https://mirror.example/api.json` fetched at 1 "),
        "{report}"
    );
}

#[test]
fn an_arm_that_cannot_be_priced_names_the_reason_it_cannot() {
    let prices = fixture_prices(10.0, 20.0);

    // No model-bearing node: there is no rate to apply to the arm's run-wide usage.
    let mut evaluation = priced_document("alpha", 1, Some(json!({"gpt-6.1-sol": "acme/one"})));
    evaluation.arms[0].runtime.nodes.clear();
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000]), ("candidate", &[10_000])],
        || Some(usage(10_000, 0)),
    );
    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    assert_eq!(summary.arms[0].models, 0);
    assert_eq!(summary.arms[0].model, None);
    let report = super::run::report(&summary);
    assert!(
        report.contains("names no model, so its run-wide usage cannot be priced"),
        "{report}"
    );

    // The same identifier under two providers is two rates, so neither one describes the arm.
    let mut evaluation = priced_document("alpha", 1, Some(json!({"gpt-6.1-sol": "acme/one"})));
    evaluation.arms[0].runtime.nodes.insert(
        openengine_cluster_protocol::NodeName::new("reviewer").unwrap(),
        serde_json::from_value(json!({
            "kind": "agent",
            "lane": {"harness": "claude", "provider": "anthropic"},
            "model": "gpt-6.1-sol"
        }))
        .unwrap(),
    );
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000]), ("candidate", &[10_000])],
        || Some(usage(10_000, 0)),
    );
    let summary = reduce_priced(&evaluation, stamp.path(), Some(&prices));
    assert_eq!(summary.arms[0].models, 2);
    assert_eq!(summary.arms[0].model, None);
    let report = super::run::report(&summary);
    assert!(
        report.contains("runs 2 models, so no single price describes its run-wide usage"),
        "{report}"
    );
}

#[test]
fn an_arm_whose_usage_is_never_complete_names_that_reason() {
    let evaluation = priced_document("alpha", 1, Some(json!({"gpt-6.1-sol": "acme/one"})));
    let stamp = TempDir::new().unwrap();
    record_samples(
        stamp.path(),
        &[("baseline", &[10_000]), ("candidate", &[10_000])],
        || {
            let mut partial = usage(10_000, 0);
            partial.complete = false;
            Some(partial)
        },
    );

    let summary = reduce_priced(&evaluation, stamp.path(), Some(&fixture_prices(10.0, 20.0)));
    assert_eq!(summary.arms[0].priced, 0);
    assert_eq!(summary.arms[0].tokens, 0);
    assert_eq!(summary.arms[0].models, 1, "the arm still names its model");
    let report = super::run::report(&summary);
    assert!(
        report.contains("recorded no complete run-wide usage, so its cost is unmeasured"),
        "{report}"
    );
    assert!(
        report.contains("recorded no complete run-wide usage, so its tokens are unmeasured"),
        "{report}"
    );
}

#[tokio::test]
async fn a_sample_is_judged_on_its_own_change_though_its_delivery_merged_the_target() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("base.txt"), "base\n").unwrap();
    git(workspace.path(), &["add", "base.txt"]);
    git(workspace.path(), &["commit", "--quiet", "-m", "base"]);
    let base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    // The target moves on after the sample was pinned to `base`.
    git(workspace.path(), &["checkout", "--quiet", "-b", "target"]);
    fs::write(workspace.path().join("target.txt"), "target\n").unwrap();
    git(workspace.path(), &["add", "target.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "target work"],
    );
    let target = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    // The sample delivers its own commit and then integrates the target, which is somebody else's
    // work and must not enter the diff its judge reads.
    git(
        workspace.path(),
        &["checkout", "--quiet", "-b", "sample", &base],
    );
    fs::write(workspace.path().join("sample.txt"), "sample\n").unwrap();
    git(workspace.path(), &["add", "sample.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "sample work"],
    );
    let delivered = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();
    git(
        workspace.path(),
        &["merge", "--quiet", "--no-edit", "target"],
    );
    let head = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    let diff = super::diff::delivered_diff(
        workspace.path(),
        &base,
        &json!({"headRevision": head, "pullRequestId": "7"}),
    )
    .await
    .unwrap();
    assert_eq!(diff.base, base, "the diff begins at the sample's own pin");
    assert_eq!(
        diff.tip, delivered,
        "the diff ends at the sample's own commit, not at the merge that integrated the target"
    );
    assert_eq!(diff.merged, vec![target]);
    assert!(diff.patch.contains("sample.txt"));
    assert!(
        !diff.patch.contains("target.txt"),
        "the target's work must not be graded as this sample's change"
    );
}

#[tokio::test]
async fn a_change_larger_than_a_revision_name_is_still_read_as_a_patch() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("base.txt"), "base\n").unwrap();
    git(workspace.path(), &["add", "base.txt"]);
    git(workspace.path(), &["commit", "--quiet", "-m", "base"]);
    let base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    // The pin budget bounds a revision name, and a real change is routinely larger than one.
    let body = "the sample wrote this line\n".repeat(4096);
    fs::write(workspace.path().join("large.txt"), &body).unwrap();
    git(workspace.path(), &["add", "large.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "large change"],
    );
    let head = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    let diff = super::diff::delivered_diff(
        workspace.path(),
        &base,
        &json!({"headRevision": head, "pullRequestId": "3"}),
    )
    .await
    .unwrap();
    assert!(
        diff.patch.len() > 90 * 1024,
        "a change of {} bytes is read whole instead of being refused as too much output",
        body.len()
    );
    assert!(diff.patch.contains("large.txt"));
}

#[tokio::test]
async fn a_sample_whose_head_cannot_be_resolved_names_the_revision_it_could_not_read() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("base.txt"), "base\n").unwrap();
    git(workspace.path(), &["add", "base.txt"]);
    git(workspace.path(), &["commit", "--quiet", "-m", "base"]);
    let base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();
    let head = "c".repeat(40);

    let problem = super::diff::delivered_diff(
        workspace.path(),
        &base,
        &json!({"headRevision": head, "pullRequestId": "12"}),
    )
    .await
    .unwrap_err();
    assert_eq!(problem.base, base);
    assert_eq!(problem.tip, None, "an unreadable head has no diff tip");
    let placeholder = problem.placeholder();
    assert!(placeholder.starts_with("no evidence: "), "{placeholder}");
    assert!(
        placeholder.contains(&head),
        "the placeholder names the revision that could not be read: {placeholder}"
    );
}

#[tokio::test]
async fn a_declared_diff_is_the_change_its_judge_reads() {
    let workspace = TempDir::new().unwrap();
    let base = "a".repeat(40);
    let patch = "diff --git a/sample.txt b/sample.txt\nnew file mode 100644\n--- /dev/null\n+++ b/sample.txt\n@@ -0,0 +1 @@\n+delivered\n";

    let diff = super::diff::delivered_diff(workspace.path(), &base, &json!({"patch": patch}))
        .await
        .unwrap();
    assert_eq!(
        diff.patch, patch,
        "a declared patch is already the change and reaches the judge verbatim"
    );
    assert_eq!(diff.base, base);
    assert_eq!(
        diff.tip, base,
        "a declared patch names no delivery revision, so the judge stays on the pin"
    );
    assert!(diff.merged.is_empty());
}

#[tokio::test]
async fn a_declared_patch_that_is_not_a_unified_diff_is_no_evidence() {
    let workspace = TempDir::new().unwrap();
    let base = "b".repeat(40);

    let empty = super::diff::delivered_diff(workspace.path(), &base, &json!({"patch": "  "}))
        .await
        .unwrap_err();
    assert_eq!(empty.base, base);
    assert_eq!(empty.tip, Some(base.clone()));
    assert!(empty.placeholder().starts_with("no evidence: "));
    assert!(
        empty.placeholder().contains("empty"),
        "an empty declared patch says why: {}",
        empty.placeholder()
    );

    let legacy = super::diff::delivered_diff(workspace.path(), &base, &json!({"patch": "legacy"}))
        .await
        .unwrap_err();
    assert!(
        legacy.placeholder().starts_with("no evidence: "),
        "{}",
        legacy.placeholder()
    );
    assert!(
        legacy.placeholder().contains("does not begin with"),
        "a patch that is not a unified diff says so: {}",
        legacy.placeholder()
    );
    assert!(
        legacy.placeholder().contains("diff --git"),
        "{}",
        legacy.placeholder()
    );

    // Neither a patch nor a receipt: the placeholder names the missing head, not an empty change.
    let absent = super::diff::delivered_diff(workspace.path(), &base, &json!({}))
        .await
        .unwrap_err();
    assert_eq!(absent.tip, None);
    assert!(
        absent
            .placeholder()
            .contains("names no delivered head revision"),
        "{}",
        absent.placeholder()
    );
}

#[tokio::test]
async fn two_arms_diff_from_their_own_pins_and_never_share_a_change() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("base.txt"), "base\n").unwrap();
    git(workspace.path(), &["add", "base.txt"]);
    git(workspace.path(), &["commit", "--quiet", "-m", "base"]);
    let root = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    // Each arm is pinned to a commit of its own and delivers one file that no other arm wrote.
    git(workspace.path(), &["checkout", "--quiet", "-b", "baseline"]);
    fs::write(workspace.path().join("baseline.txt"), "baseline\n").unwrap();
    git(workspace.path(), &["add", "baseline.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "baseline pin"],
    );
    let baseline_base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();
    fs::write(
        workspace.path().join("baseline-change.txt"),
        "baseline change\n",
    )
    .unwrap();
    git(workspace.path(), &["add", "baseline-change.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "baseline change"],
    );
    let baseline_head = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    git(
        workspace.path(),
        &["checkout", "--quiet", "-b", "candidate", &root],
    );
    fs::write(workspace.path().join("candidate.txt"), "candidate\n").unwrap();
    git(workspace.path(), &["add", "candidate.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "candidate pin"],
    );
    let candidate_base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();
    fs::write(
        workspace.path().join("candidate-change.txt"),
        "candidate change\n",
    )
    .unwrap();
    git(workspace.path(), &["add", "candidate-change.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "candidate change"],
    );
    let candidate_head = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    let baseline = super::diff::delivered_diff(
        workspace.path(),
        &baseline_base,
        &json!({"headRevision": baseline_head}),
    )
    .await
    .unwrap();
    let candidate = super::diff::delivered_diff(
        workspace.path(),
        &candidate_base,
        &json!({"headRevision": candidate_head}),
    )
    .await
    .unwrap();

    assert_ne!(
        baseline.patch, candidate.patch,
        "two arms never share a diff"
    );
    assert_eq!(
        baseline.base, baseline_base,
        "each diff starts at its own pin"
    );
    assert_eq!(baseline.tip, baseline_head);
    assert_eq!(
        candidate.base, candidate_base,
        "each diff starts at its own pin"
    );
    assert_eq!(candidate.tip, candidate_head);
    assert!(baseline.patch.contains("baseline-change.txt"));
    assert!(
        !baseline.patch.contains("candidate-change.txt")
            && !baseline.patch.contains("candidate.txt"),
        "the baseline judge never reads the candidate's change or pin"
    );
    assert!(candidate.patch.contains("candidate-change.txt"));
    assert!(
        !candidate.patch.contains("baseline-change.txt")
            && !candidate.patch.contains("baseline.txt"),
        "the candidate judge never reads the baseline's change or pin"
    );
}

#[tokio::test]
async fn a_base_that_is_not_an_ancestor_of_the_head_is_no_evidence() {
    let workspace = TempDir::new().unwrap();
    git(
        workspace.path(),
        &["init", "--quiet", "--initial-branch=main"],
    );
    fs::write(workspace.path().join("base.txt"), "base\n").unwrap();
    git(workspace.path(), &["add", "base.txt"]);
    git(workspace.path(), &["commit", "--quiet", "-m", "base"]);
    let root = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    // The sample was pinned to a commit on another line of history than the one it delivered.
    git(
        workspace.path(),
        &["checkout", "--quiet", "-b", "unrelated", &root],
    );
    fs::write(workspace.path().join("unrelated.txt"), "unrelated\n").unwrap();
    git(workspace.path(), &["add", "unrelated.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "unrelated work"],
    );
    let base = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    git(
        workspace.path(),
        &["checkout", "--quiet", "--detach", &root],
    );
    fs::write(workspace.path().join("change.txt"), "delivered\n").unwrap();
    git(workspace.path(), &["add", "change.txt"]);
    git(
        workspace.path(),
        &["commit", "--quiet", "-m", "delivered work"],
    );
    let head = git(workspace.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    let problem =
        super::diff::delivered_diff(workspace.path(), &base, &json!({"headRevision": head}))
            .await
            .unwrap_err();
    assert_eq!(problem.base, base);
    assert_eq!(problem.tip, Some(head.clone()));
    let placeholder = problem.placeholder();
    assert!(placeholder.starts_with("no evidence: "), "{placeholder}");
    assert!(
        placeholder.contains(&base) && placeholder.contains(&head),
        "the placeholder names both revisions it could not connect: {placeholder}"
    );
}

#[test]
fn a_pass_that_reports_missing_evidence_is_downgraded_once() {
    use super::run::{JudgeResult, SampleStatus, Verdict, normalize_judge};

    // The exact reason the motivating stamp recorded for its false pass: the missing evidence is
    // named at the end of the sentence, after the trait's own discussion.
    let unreachable = "The dependency install for the full gate could not be completed because the \
                       npm registry is unreachable from this runtime";
    let mut judge = JudgeResult {
        run_id: "judge".to_owned(),
        status: SampleStatus::Succeeded,
        verdicts: vec![
            Verdict {
                id: "c5".to_owned(),
                pass: true,
                reason: unreachable.to_owned(),
            },
            Verdict {
                id: "tests".to_owned(),
                pass: true,
                reason: "the new test covers the change".to_owned(),
            },
            Verdict {
                id: "style".to_owned(),
                pass: false,
                reason: "no evidence: the patch is empty".to_owned(),
            },
            Verdict {
                id: "lint".to_owned(),
                pass: true,
                reason: "the change reads cleanly, though the lint gate did not run here"
                    .to_owned(),
            },
        ],
        reason: None,
    };
    normalize_judge(&mut judge);
    assert!(
        !judge.verdicts[0].pass,
        "a pass whose reason names a gate that could not run is not a pass"
    );
    assert_eq!(
        judge.verdicts[0].reason,
        format!("no evidence: {unreachable}"),
        "the judge's own words are kept behind the shared prefix"
    );
    assert!(judge.verdicts[1].pass, "an evidenced pass is left alone");
    assert_eq!(judge.verdicts[1].reason, "the new test covers the change");
    assert_eq!(
        judge.verdicts[2].reason, "no evidence: the patch is empty",
        "a failed verdict is never prefixed again"
    );
    assert!(
        !judge.verdicts[3].pass,
        "a gate that did not run is not a pass even when the change itself reads well"
    );
    assert_eq!(
        judge.verdicts[3].reason,
        "no evidence: the change reads cleanly, though the lint gate did not run here"
    );

    normalize_judge(&mut judge);
    assert_eq!(
        judge.verdicts[0].reason,
        format!("no evidence: {unreachable}"),
        "the downgrade is applied once"
    );
}

#[test]
fn the_report_names_each_delivery_and_the_placeholder_its_judge_read() {
    use super::run::{
        Delivery, DiffRecord, JUDGE_DIFF_ARTIFACT, JUDGE_DIRECTORY, sample_directory, write_json,
    };

    let evaluation = judged_document("alpha", 1, json!([{"id": "quality", "weight": 1.0}]));
    let stamp = TempDir::new().unwrap();
    let mut delivered = succeeded("run-delivered", None, None);
    delivered.output = Some(json!({
        "headRevision": "d".repeat(40),
        "pullRequestId": "7",
        "links": {
            "url": "https://example.test/acme/project/pull/7",
            "commitUrl": "https://example.test/acme/project/commit/d"
        }
    }));
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "baseline",
            sample: 0,
            result: delivered,
            verdicts: &[("quality", true)],
        },
    );
    let placeholder = "no evidence: the sample's output names no delivered head revision";
    let directory = sample_directory(stamp.path(), "baseline", 0);
    write_json(
        &directory.join(JUDGE_DIRECTORY).join(JUDGE_DIFF_ARTIFACT),
        &DiffRecord {
            delivery: Delivery {
                head_revision: Some("d".repeat(40)),
                pull_request_id: Some("7".to_owned()),
                url: Some("https://example.test/acme/project/pull/7".to_owned()),
                commit_url: Some("https://example.test/acme/project/commit/d".to_owned()),
                base_revision: Some("a".repeat(40)),
                tip_revision: None,
                problem: Some(placeholder.to_owned()),
                ..Delivery::default()
            },
            patch: placeholder.to_owned(),
        },
    )
    .unwrap();
    // An older stamp has no `judge/diff.json`, so its delivery is read back from the receipt in
    // the sample's own output.
    let mut legacy = succeeded("run-candidate", None, None);
    legacy.output = Some(json!({"headRevision": "e".repeat(40)}));
    record_sample(
        stamp.path(),
        RecordedSample {
            arm: "candidate",
            sample: 0,
            result: legacy,
            verdicts: &[("quality", true)],
        },
    );

    let summary = reduce(&evaluation, stamp.path());
    let baseline = &summary.samples[0];
    let delivery = baseline.delivery.as_ref().expect("the recorded delivery");
    assert_eq!(
        delivery.head_revision.as_deref(),
        Some("d".repeat(40).as_str())
    );
    assert_eq!(delivery.pull_request_id.as_deref(), Some("7"));
    assert_eq!(
        delivery.url.as_deref(),
        Some("https://example.test/acme/project/pull/7")
    );
    assert_eq!(
        delivery.base_revision.as_deref(),
        Some("a".repeat(40).as_str())
    );
    assert_eq!(delivery.problem.as_deref(), Some(placeholder));
    let legacy = summary.samples[1]
        .delivery
        .as_ref()
        .expect("a stamp without a diff artifact keeps its recorded receipt");
    assert_eq!(
        legacy.head_revision.as_deref(),
        Some("e".repeat(40).as_str())
    );
    assert_eq!(
        legacy.base_revision, None,
        "a receipt alone records no diff provenance"
    );

    let report = super::run::report(&summary);
    let deliveries = report
        .split("## Deliveries")
        .nth(1)
        .expect("the report has a deliveries section")
        .split("## Verdicts")
        .next()
        .unwrap();
    assert!(deliveries.contains("https://example.test/acme/project/pull/7"));
    assert!(deliveries.contains(placeholder));
    assert!(
        deliveries.contains("| candidate | 0 | eeeeeeee"),
        "the legacy sample's receipt is reported without diff columns it never recorded"
    );
}
