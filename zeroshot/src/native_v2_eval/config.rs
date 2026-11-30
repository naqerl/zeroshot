//! Resolution of an eval's execution configuration.
//!
//! An eval is authored once and run many times, so everything `eval run` needs is either in the
//! document or supplied on the command line. This module owns that meeting point: which named
//! target receives the samples, which built-in template judges them, and the exact source each arm
//! is pinned to for the whole run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use openengine_cluster_protocol::{
    GraphSpec, NodeRuntimeBinding, RuntimePlan, SourceBranchId, SourceRevisionId,
};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::native_v2_admission::{DeliveryPolicy, NativeV2Admission};
use crate::native_v2_cli::{BuiltinGraphTemplate, TemplateDelivery};

use super::{EvalArm, EvalDocument, EvalError, EvalStore};

const PIN_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_GIT_OUTPUT: usize = 64 * 1024;

/// The largest diff one sample's change may print before its judge is told it is unavailable.
///
/// Pinning only ever reads a revision or a branch name, so [`MAX_GIT_OUTPUT`] is far too small for
/// a patch. This bound is the whole change of one sample, which is read once and then truncated to
/// the judge's own patch budget.
const MAX_DIFF_OUTPUT: usize = 8 * 1024 * 1024;
/// How much of a failed command's stderr an eval's own error message repeats.
const MAX_GIT_DIAGNOSTIC: usize = 512;

/// The checkout an eval store belongs to.
///
/// `EvalStore` owns `<workspace>/.zeroshot/evals`, so a named run's source selection reads the
/// workspace the eval document was stored in rather than the folder the command happens to run in.
pub(crate) fn workspace_root(store: &EvalStore) -> Result<PathBuf, EvalError> {
    let root = store.root();
    let workspace = root.parent().and_then(Path::parent).ok_or_else(|| {
        EvalError::Invalid(format!(
            "eval store {} is not a .zeroshot/evals directory inside a workspace",
            root.display()
        ))
    })?;
    Ok(workspace.to_path_buf())
}

/// Resolve the named target that receives this eval's sample runs.
///
/// `requested` is the command line's `--target`; it wins over the document so one stored eval can
/// be compared on more than one target. An eval that names neither is refused rather than run
/// locally, because a sample executed in the caller's own checkout is not a comparable measurement.
pub(crate) fn resolve_target(
    document: &EvalDocument,
    requested: Option<&str>,
) -> Result<String, EvalError> {
    let target = requested
        .map(str::trim)
        .filter(|target| !target.is_empty())
        .or_else(|| {
            document
                .target
                .as_deref()
                .map(str::trim)
                .filter(|target| !target.is_empty())
        });
    target.map(str::to_owned).ok_or_else(|| {
        EvalError::Invalid(format!(
            "eval {:?} requires a nonempty target: pass --target NAME or set target in the eval document",
            document.slug
        ))
    })
}

/// Expand the eval's judging template into the graph and runtime one sample is judged by.
///
/// A document without a `judge` object keeps the sample runs' outputs as the result. A document
/// that names a template the binary does not ship is a named error: the document came from another
/// version or from a typo, and guessing a fallback would judge with a graph the author never chose.
pub(crate) fn judge_plan(document: &EvalDocument) -> Result<Option<JudgePlan>, EvalError> {
    let Some(judge) = &document.judge else {
        return Ok(None);
    };
    let template = BuiltinGraphTemplate::parse(&judge.template).ok_or_else(|| {
        EvalError::Invalid(format!(
            "eval {:?} names unknown judge template {:?}; available templates: {}",
            document.slug,
            judge.template,
            available_templates()
        ))
    })?;
    if document.scoring.criteria.is_empty() {
        return Err(EvalError::Invalid(format!(
            "eval {:?} declares judge template {:?} but no scoring criteria to judge against",
            document.slug, judge.template
        )));
    }
    let graph = template
        .materialize(TemplateDelivery::None)
        .map_err(|error| {
            EvalError::Invalid(format!(
                "eval {:?} cannot expand judge template {:?}: {error}",
                document.slug, judge.template
            ))
        })?;
    let runtime = judge_runtime(document, template, &graph)?;
    Ok(Some(JudgePlan { graph, runtime }))
}

/// Check the derived judge runtime against the judge graph before any sample is submitted.
///
/// `judge_runtime` clears the arm's postmortem source node, which is the one arm-owned fact that
/// cannot be carried into a different graph. The rest of admission is still graph-dependent, so the
/// complete pair is validated here rather than discovered while the first sample is judged.
pub(crate) async fn validate_judge_plan(
    document: &EvalDocument,
    judge: &JudgePlan,
) -> Result<(), EvalError> {
    NativeV2Admission
        .validate_profile(&judge.graph, &judge.runtime, DeliveryPolicy::Optional)
        .await
        .map_err(|error| {
            EvalError::Invalid(format!(
                "eval {:?} cannot derive a judge runtime: {error}",
                document.slug
            ))
        })
}

/// The judging graph an eval selected, with the runtime it runs on.
#[derive(Debug)]
pub(crate) struct JudgePlan {
    /// The template expanded into a runnable graph.
    pub(crate) graph: GraphSpec,
    /// The runtime that binds every agent of [`Self::graph`].
    pub(crate) runtime: RuntimePlan,
}

fn available_templates() -> String {
    BuiltinGraphTemplate::all()
        .iter()
        .map(|template| template.name())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The source selection one arm's samples are submitted with.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArmSource {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) branch: Option<SourceBranchId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) revision: Option<SourceRevisionId>,
    /// The branch this sample's delivery targets, which is not the arm's own head branch.
    ///
    /// It is absent from a pinned arm source, because one arm's source is shared by every sample
    /// and each sample derives its own branch from the stamp it is measured in. It is present in
    /// the source a sample records, so the evidence says which branch received the delivered work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_branch: Option<SourceBranchId>,
}

impl ArmSource {
    /// The same source, submitted so that its delivery targets `branch`.
    ///
    /// Pinning keeps the arm source branch-free, so the stamp's record of what was measured stays
    /// one revision per arm while every sample still delivers onto a branch of its own.
    pub(crate) fn with_target_branch(mut self, branch: SourceBranchId) -> Self {
        self.target_branch = Some(branch);
        self
    }
}

/// Read one arm's `head` as the source the target should check out.
///
/// An eval may pin an arm to either a branch name or an exact commit, and the two travel in
/// different fields, so the shape of `head` decides where it goes: a full Git object name is an
/// exact revision, anything else names a branch that is resolved exactly once below. Sending a
/// branch name as a revision would ask the target for a commit by that name and fail, and leaving a
/// branch unresolved would let it move between samples and the judge.
pub(crate) fn arm_source(document: &EvalDocument, arm: &EvalArm) -> Result<ArmSource, EvalError> {
    let head = arm.head.trim();
    if head.is_empty() {
        return Err(EvalError::Invalid(format!(
            "eval {:?} arm {:?} requires a nonempty head",
            document.slug, arm.id
        )));
    }
    let unusable = || {
        EvalError::Invalid(format!(
            "eval {:?} arm {:?} has an unusable head {head:?}",
            document.slug, arm.id
        ))
    };
    if is_object_id(head) {
        return Ok(ArmSource {
            branch: None,
            revision: Some(SourceRevisionId::new(head).map_err(|_| unusable())?),
            target_branch: None,
        });
    }
    Ok(ArmSource {
        branch: Some(SourceBranchId::new(head).map_err(|_| unusable())?),
        revision: None,
        target_branch: None,
    })
}

/// Resolve every branch-named arm once, before the first sample is submitted.
///
/// The returned source is reused for every sample of that arm and for the judge, so a branch that
/// moves while an eval runs cannot split the comparison. A branch that cannot be resolved is
/// refused instead of sent as a name, because resolving it per submission is exactly the drift this
/// pin exists to prevent.
pub(crate) async fn pin_arm_source(
    workspace: &Path,
    document: &EvalDocument,
    arm: &EvalArm,
) -> Result<ArmSource, EvalError> {
    let mut source = arm_source(document, arm)?;
    let Some(branch) = source.branch.as_ref() else {
        return Ok(source);
    };
    let revision = resolve_branch(workspace, branch.as_str())
        .await
        .ok_or_else(|| {
            EvalError::Invalid(format!(
                "eval {:?} arm {:?} cannot resolve head branch {:?} to a revision",
                document.slug,
                arm.id,
                branch.as_str()
            ))
        })?;
    source.branch = None;
    source.revision = Some(revision);
    Ok(source)
}

/// The branch one sample's delivery targets.
///
/// Every sample of an arm is submitted from the same pinned revision, and a delivery integrates
/// its target branch before publishing. A shared target would therefore hand the first sample's
/// delivered work to the second sample as its base, and the second sample's tree would contain the
/// first sample's commits: the arms would stop being comparable, and a sample would be judged on
/// work it never did. Each sample gets its own branch instead.
///
/// The name is derived from the stamp, the arm and the sample index rather than stored in the
/// document. A resumed stamp therefore continues the branches its earlier pass created, and
/// `--restart`, which starts a new stamp, starts from fresh branches instead of inheriting an
/// earlier measurement's history. The branch is created by [`ensure_sample_branch`] before the
/// pass submits anything and is never deleted, not even by `zeroshot eval clean`, because the
/// target's reviews and merges reference it; a finished eval leaves one branch per sample per
/// stamp on the remote.
///
/// The three components are checked one by one so a refusal can name the value that cannot be a
/// branch component, and the composed name is checked separately because three usable components
/// can still exceed the 255 bytes a Git branch name has. Renaming the eval is the only fix for a
/// slug that cannot be a component, so the error never advises `--stamp` for it.
pub(crate) fn sample_target_branch(
    document: &EvalDocument,
    stamp: &str,
    arm: &str,
    sample: u32,
) -> Result<SourceBranchId, EvalError> {
    let slug = document.slug.as_str();
    for (kind, value) in [("slug", slug), ("arm id", arm)] {
        SourceBranchId::new(value.to_owned()).map_err(|_| {
            EvalError::Invalid(format!(
                "eval {slug:?} cannot name the target branch of its sample {sample}: the \
                 {kind} {value:?} cannot be a Git branch component, so no sample branch can be \
                 built from it; rename it in the eval document",
            ))
        })?;
    }
    SourceBranchId::new(stamp.to_owned()).map_err(|_| {
        EvalError::Invalid(format!(
            "eval {slug:?} cannot name the target branch of sample {sample} of arm {arm:?}: the \
             stamp {stamp:?} cannot be a Git branch component; pass --stamp with a name that is \
             one",
        ))
    })?;
    let name = format!("eval/{slug}/{arm}/{sample}-{stamp}");
    SourceBranchId::new(name.clone()).map_err(|_| {
        EvalError::Invalid(format!(
            "eval {slug:?} cannot name the target branch of sample {sample} of arm {arm:?}: \
             {name:?} is {} bytes and a Git branch name has 255; shorten the eval slug, the arm \
             id or the stamp",
            name.len(),
        ))
    })
}

/// Create one sample's target branch on `origin` at the arm's pinned revision.
///
/// A sample's delivery integrates its target branch before publishing, so the branch has to exist
/// before the sample is submitted. Creating it here rather than teaching delivery to create a
/// missing base keeps that fallback out of ordinary runs, where a mistyped branch should fail
/// loudly instead of silently branching from nothing. `origin` is the remote the arm heads are
/// resolved from, so a sample is always delivered onto a branch of the repository it was pinned
/// from.
///
/// A branch that already holds the pinned revision is accepted, which is what lets a resumed stamp
/// and a repeated sample reuse it. One that holds anything else is refused by name: overwriting it
/// would discard the evidence of another measurement, and reusing it would hand this sample a base
/// it never agreed to.
pub(crate) async fn ensure_sample_branch(
    workspace: &Path,
    document: &EvalDocument,
    branch: &SourceBranchId,
    revision: &SourceRevisionId,
) -> Result<(), EvalError> {
    let name = branch.as_str();
    let revision = revision.as_str();
    let reference = format!("refs/heads/{name}");
    let listing = git_command(workspace, &["ls-remote", "--heads", "origin", &reference])
        .await
        .map_err(|error| {
            EvalError::Invalid(format!(
                "eval {:?} cannot read origin for sample target branch {name:?}: {error}",
                document.slug
            ))
        })?;
    if let Some(existing) = listing.split_whitespace().next() {
        if existing == revision {
            return Ok(());
        }
        return Err(EvalError::Invalid(format!(
            "eval {:?} sample target branch {name:?} already points at {existing} instead of the \
             pinned revision {revision}; a sample never delivers onto another sample's commits: \
             delete it with `git push origin --delete {name}`, or pass --restart to measure a new \
             stamp",
            document.slug
        )));
    }
    // A branch only the remote has leaves the pinned commit out of this checkout, and a push
    // cannot send an object it does not have.
    let commit = format!("{revision}^{{commit}}");
    if git(workspace, &["rev-parse", "--verify", &commit])
        .await
        .is_none()
    {
        git_command(
            workspace,
            &["fetch", "--quiet", "--no-tags", "origin", revision],
        )
        .await
        .map_err(|error| {
            EvalError::Invalid(format!(
                "eval {:?} cannot fetch pinned revision {revision} for sample target branch \
                     {name:?}: {error}",
                document.slug
            ))
        })?;
    }
    let refspec = format!("{revision}:refs/heads/{name}");
    git_command(workspace, &["push", "origin", &refspec])
        .await
        .map_err(|error| {
            EvalError::Invalid(format!(
                "eval {:?} cannot create sample target branch {name:?} at {revision} on origin: \
                 {error}",
                document.slug
            ))
        })?;
    Ok(())
}

pub(crate) fn is_object_id(head: &str) -> bool {
    matches!(head.len(), 40 | 64) && head.bytes().all(|byte| byte.is_ascii_hexdigit())
}

async fn resolve_branch(workspace: &Path, branch: &str) -> Option<SourceRevisionId> {
    let local = [
        format!("refs/remotes/origin/{branch}^{{commit}}"),
        format!("refs/heads/{branch}^{{commit}}"),
    ];
    for reference in local {
        if let Some(revision) = git(workspace, &["rev-parse", "--verify", &reference]).await {
            if let Ok(revision) = SourceRevisionId::new(revision.trim()) {
                return Some(revision);
            }
        }
    }
    let reference = format!("refs/heads/{branch}");
    let output = git(workspace, &["ls-remote", "--heads", "origin", &reference]).await?;
    let revision = output.split_whitespace().next()?;
    SourceRevisionId::new(revision).ok()
}

/// Run one bounded Git command and keep what it printed.
///
/// [`git`] only answers what a successful command printed, which is all pinning needs. A command
/// whose failure becomes a named eval error has to say why it failed, so the same launch runs here
/// and its stderr is bounded into a diagnostic instead of being dropped.
pub(crate) async fn git_command(workspace: &Path, args: &[&str]) -> Result<String, String> {
    let bytes = git_bounded(workspace, args, MAX_GIT_OUTPUT).await?;
    String::from_utf8(bytes).map_err(|_| format!("git {args:?} printed non-UTF-8 output"))
}

/// Read one sample's complete diff, bounded by the patch budget rather than the pin budget.
///
/// A patch is content, not a revision name: a file may hold bytes that are not UTF-8, and losing
/// those bytes must not cost the sample its diff. They are replaced rather than rejected, so the
/// judge still reads the rest of the change.
pub(crate) async fn git_diff(workspace: &Path, args: &[&str]) -> Result<String, String> {
    let bytes = git_bounded(workspace, args, MAX_DIFF_OUTPUT).await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

async fn git_bounded(workspace: &Path, args: &[&str], limit: usize) -> Result<Vec<u8>, String> {
    let output = git_output(workspace, args).await?;
    if !output.status.success() {
        return Err(git_diagnostic(&output.stderr, output.status.code()));
    }
    if output.stdout.len() > limit {
        return Err(format!("git {args:?} printed too much output"));
    }
    Ok(output.stdout)
}

/// Run one bounded Git command and report whether it answered yes or no.
///
/// `merge-base --is-ancestor` says no with exit status 1 rather than an error, so a caller that
/// asks a question needs that status instead of the diagnostic a failed command produces.
pub(crate) async fn git_succeeds(workspace: &Path, args: &[&str]) -> Result<bool, String> {
    let output = git_output(workspace, args).await?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(git_diagnostic(&output.stderr, output.status.code())),
    }
}

async fn git_output(workspace: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    let mut command = Command::new(
        std::env::var_os("ZEROSHOT_TARGET_GIT_PROGRAM").unwrap_or_else(|| "git".into()),
    );
    crate::native_v2_delivery::command::remove_repository_environment(command.as_std_mut());
    command
        .kill_on_drop(true)
        .current_dir(workspace)
        .env("LANG", "C")
        .env("GIT_TERMINAL_PROMPT", "0")
        .arg("-c")
        .arg("core.hooksPath=/dev/null")
        .args(args)
        .stdin(Stdio::null());
    if let Ok(native) = crate::native_v2_local::capture_local_native_environment(workspace) {
        command.envs(native);
    }
    tokio::time::timeout(PIN_TIMEOUT, command.output())
        .await
        .map_err(|_| format!("git {args:?} did not finish in time"))?
        .map_err(|error| format!("git {args:?} could not start: {error}"))
}

async fn git(workspace: &Path, args: &[&str]) -> Option<String> {
    git_command(workspace, args).await.ok()
}

/// Bound one failed command's stderr into an error message an author can act on.
fn git_diagnostic(stderr: &[u8], code: Option<i32>) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect::<String>();
    let text = text.trim();
    let mut bounded = String::new();
    for character in text.chars() {
        if bounded.len() + character.len_utf8() > MAX_GIT_DIAGNOSTIC {
            break;
        }
        bounded.push(character);
    }
    let status = match code {
        Some(code) => format!("exit status {code}"),
        None => "no exit status".to_owned(),
    };
    if bounded.is_empty() {
        status
    } else {
        format!("{status}: {bounded}")
    }
}

/// Build the runtime that judges one sample.
///
/// An eval authors a runtime per arm, never one for the judge, so the judge borrows the lane of
/// the first arm that binds an agent: the eval already decided who runs its samples, and judging
/// them on that same lane keeps the comparison reproducible. Every agent the judge graph declares
/// is bound to that lane; a template that also needs a non-agent worker is refused instead of
/// guessed at.
///
/// Global agents are rebuilt explicitly instead of copied: an arm's postmortem source node names a
/// node of that arm's graph, which the judge graph need not contain. Clearing it keeps the judge's
/// own postmortem on its authored agent while preserving the rest of the arm's policy.
pub(crate) fn judge_runtime(
    document: &EvalDocument,
    template: BuiltinGraphTemplate,
    graph: &GraphSpec,
) -> Result<RuntimePlan, EvalError> {
    let (source, binding) = document
        .arms
        .iter()
        .find_map(|arm| {
            arm.runtime
                .nodes
                .values()
                .find(|binding| matches!(binding, NodeRuntimeBinding::Agent { .. }))
                .map(|binding| (&arm.runtime, binding))
        })
        .ok_or_else(|| {
            EvalError::Invalid(format!(
                "eval {:?} cannot derive a judge runtime: no arm binds an agent node",
                document.slug
            ))
        })?;
    let NodeRuntimeBinding::Agent {
        lane,
        model,
        effort,
        harness_config,
        context_window,
        max_tokens,
        session_scope,
        connections,
    } = binding
    else {
        unreachable!("the selected binding is an agent binding")
    };

    let mut nodes = BTreeMap::new();
    for (name, delivery) in crate::native_v2_admission::executable_runtime_roles(&graph.root) {
        if delivery {
            return Err(EvalError::Invalid(format!(
                "eval {:?} cannot judge with template {:?}: the template needs a delivery worker",
                document.slug,
                template.name()
            )));
        }
        nodes.insert(
            name,
            NodeRuntimeBinding::Agent {
                lane: lane.clone(),
                model: model.clone(),
                effort: *effort,
                harness_config: harness_config.clone(),
                context_window: *context_window,
                max_tokens: *max_tokens,
                session_scope: *session_scope,
                connections: connections.clone(),
            },
        );
    }

    let mut global_agents = source.global_agents.clone();
    global_agents.postmortem.source_node = None;
    let runtime = RuntimePlan {
        harness: source.harness.clone(),
        provider: source.provider.clone(),
        size: source.size.clone(),
        max_concurrency: source.max_concurrency,
        workspace_checkpoints: source.workspace_checkpoints,
        active_memory: source.active_memory.clone(),
        global_agents,
        nodes,
    };
    crate::native_v2_admission::validate_global_agents(&runtime).map_err(|error| {
        EvalError::Invalid(format!(
            "eval {:?} cannot derive a judge runtime: {error}",
            document.slug
        ))
    })?;
    Ok(runtime)
}
