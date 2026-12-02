//! Resolution of an eval's execution configuration.
//!
//! An eval is authored once and run many times, so everything `eval run` needs is either in the
//! document or supplied on the command line. This module owns that meeting point: which named
//! target receives the samples, which built-in template judges them, and the exact source each arm
//! is pinned to for the whole run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use openengine_cluster_protocol::{
    GraphSpec, NodeRuntimeBinding, RuntimePlan, SourceBranchId, SourceRevisionId,
};
use serde::{Deserialize, Serialize};

use crate::native_v2_admission::{DeliveryPolicy, NativeV2Admission};
use crate::native_v2_cli::{BuiltinGraphTemplate, TemplateDelivery};

use super::{EvalArm, EvalDocument, EvalError, EvalStore};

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
/// An eval pins an arm to the exact commit its samples and judge start from. Resolving a branch name
/// here would execute local Git and read the network, which an eval never does, so a branch head is
/// refused with that reason instead of being resolved; the platform also cannot resolve it without a
/// command on its side, and an eval names the capability it lacks rather than pretending.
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
    if !is_object_id(head) {
        return Err(EvalError::Invalid(format!(
            "eval {:?} arm {:?} names the head {head:?}, but an eval does not run Git: pass the \
             exact commit an arm starts from instead of a branch name",
            document.slug, arm.id
        )));
    }
    Ok(ArmSource {
        branch: None,
        revision: Some(SourceRevisionId::new(head).map_err(|_| unusable())?),
        target_branch: None,
    })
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
/// earlier measurement's history. The platform creates that branch when it accepts the sample,
/// because the pass creates and pushes nothing itself, and the branch is never deleted, not even
/// by `zeroshot eval clean`, because the target's reviews and merges reference it; a finished eval
/// leaves one branch per sample per stamp on the target.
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

pub(crate) fn is_object_id(head: &str) -> bool {
    matches!(head.len(), 40 | 64) && head.bytes().all(|byte| byte.is_ascii_hexdigit())
}
