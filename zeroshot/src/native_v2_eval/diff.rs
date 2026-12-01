//! The change one sample actually delivered, as the patch its judge reads.
//!
//! A sample run's terminal output is a delivery receipt, not a diff: it names the revision that was
//! published and the review that received it. Feeding that receipt to a judge asks it to grade a
//! few hundred bytes of metadata against the traits, which is why a judge can pass a trait without
//! ever seeing the change. The patch is the change between the revision the sample was pinned to
//! and the revision its delivery published, so every judge is given its own sample's diff.
//!
//! A delivery may merge the target branch into its candidate, and the merge brings the target's
//! commits into the published history. Diffing the pinned base against the merged head would then
//! show the whole target branch instead of the sample's work: in the stamp that motivated this
//! module, two samples' receipts produced 234 and 233 changed files while their own changes touched
//! 11 and 10. When a merge's non-first parent is not already part of the base, the diff therefore
//! ends at the merge's first parent, which is the candidate the sample delivered, and the merged
//! parents are recorded beside it.
//!
//! A sample that cannot produce a diff is still judged, so its placeholder names what went wrong
//! instead of being mistaken for an empty change.

use std::path::Path;

use serde_json::Value;

use super::config;

/// The prefix every patch starts with when it is a real diff.
pub(crate) const PATCH_PREFIX: &str = "diff --git ";

/// The prefix a judge reads instead of a patch when no change could be produced.
pub(crate) const NO_EVIDENCE_PREFIX: &str = "no evidence: ";

/// One sample's delivered change and the revisions it spans.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SampleDiff {
    /// The exact patch handed to the judge, starting with [`PATCH_PREFIX`].
    pub patch: String,
    /// The revision the sample was pinned to, as recorded in its own source.
    pub base: String,
    /// The revision whose tree ends the diff, which the judge is submitted at.
    pub tip: String,
    /// Non-first parents of a merge the reduction removed, so the evidence shows what it skipped.
    pub merged: Vec<String>,
}

/// Why one sample produced no diff, naming the revisions an author would inspect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DiffProblem {
    /// The revision the sample was pinned to.
    pub base: String,
    /// The revision that would have ended the diff, when one could be resolved at all.
    pub tip: Option<String>,
    /// Merged parents the reduction removed before the diff failed.
    pub merged: Vec<String>,
    /// One bounded sentence naming what prevented the diff, without the placeholder prefix.
    pub cause: String,
}

impl DiffProblem {
    /// The exact text a judge receives in place of a patch.
    pub(crate) fn placeholder(&self) -> String {
        format!("{NO_EVIDENCE_PREFIX}{}", self.cause)
    }

    fn new(base: &str, tip: Option<String>, merged: Vec<String>, cause: String) -> Self {
        Self {
            base: base.to_owned(),
            tip,
            merged,
            cause,
        }
    }
}

/// Derive the change one sample delivered from its terminal output.
///
/// A sample whose graph returned a `patch` field already names its change, so that patch is used
/// verbatim. Otherwise the output has to be a delivery receipt: its `headRevision` is fetched when
/// this checkout does not hold it yet, reduced to the sample's own commits, and diffed against the
/// sample's pinned revision. Every failure becomes a [`DiffProblem`] rather than an error, because
/// a sample without a diff still has traits to judge.
pub(crate) async fn delivered_diff(
    workspace: &Path,
    base: &str,
    output: &Value,
) -> Result<SampleDiff, DiffProblem> {
    if let Some(patch) = output.get("patch").and_then(Value::as_str) {
        return declared(base, patch);
    }
    let Some(head) = output.get("headRevision").and_then(Value::as_str) else {
        return Err(DiffProblem::new(
            base,
            None,
            Vec::new(),
            "the sample's output names no delivered head revision and holds no patch".to_owned(),
        ));
    };
    if !config::is_object_id(head) {
        return Err(DiffProblem::new(
            base,
            None,
            Vec::new(),
            format!("the recorded delivered head revision {head:?} is not a Git object id"),
        ));
    }
    let head = resolve_head(
        workspace,
        head,
        output.get("pullRequestId").and_then(Value::as_str),
    )
    .await
    .map_err(|cause| DiffProblem::new(base, None, Vec::new(), cause))?;
    let (tip, merged) = reduce_merge(workspace, &head, base)
        .await
        .map_err(|cause| DiffProblem::new(base, Some(head.clone()), Vec::new(), cause))?;
    match config::git_succeeds(workspace, &["merge-base", "--is-ancestor", base, &tip]).await {
        Ok(true) => {}
        Ok(false) => {
            let cause =
                format!("the arm base revision {base} is not an ancestor of the diff tip {tip}");
            return Err(DiffProblem::new(base, Some(tip), merged, cause));
        }
        Err(error) => {
            let cause = format!(
                "cannot check whether the arm base revision {base} is an ancestor of the diff tip \
                 {tip}: {error}"
            );
            return Err(DiffProblem::new(base, Some(tip), merged, cause));
        }
    }
    let patch = config::git_diff(
        workspace,
        &[
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--unified=3",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            base,
            &tip,
        ],
    )
    .await
    .map_err(|error| {
        DiffProblem::new(
            base,
            Some(tip.clone()),
            merged.clone(),
            format!("cannot read the change between {base} and {tip}: {error}"),
        )
    })?;
    if patch.trim().is_empty() {
        return Err(DiffProblem::new(
            base,
            Some(tip.clone()),
            merged.clone(),
            format!("the change between {base} and {tip} is empty"),
        ));
    }
    if !patch.starts_with(PATCH_PREFIX) {
        return Err(DiffProblem::new(
            base,
            Some(tip),
            merged.clone(),
            "git did not produce a unified diff for the delivered change".to_owned(),
        ));
    }
    Ok(SampleDiff {
        patch,
        base: base.to_owned(),
        tip,
        merged,
    })
}

/// A patch the sample's own graph returned, which is already its change.
fn declared(base: &str, patch: &str) -> Result<SampleDiff, DiffProblem> {
    if patch.trim().is_empty() {
        return Err(DiffProblem::new(
            base,
            Some(base.to_owned()),
            Vec::new(),
            "the sample's recorded patch is empty".to_owned(),
        ));
    }
    if !patch.starts_with(PATCH_PREFIX) {
        return Err(DiffProblem::new(
            base,
            Some(base.to_owned()),
            Vec::new(),
            format!("the sample's recorded patch does not begin with {PATCH_PREFIX:?}"),
        ));
    }
    Ok(SampleDiff {
        patch: patch.to_owned(),
        base: base.to_owned(),
        tip: base.to_owned(),
        merged: Vec::new(),
    })
}

/// End the diff at the sample's own commit when the published head is a merge with foreign parents.
///
/// Delivery integrates the target branch, so a merge's later parents are usually already part of
/// the base and need no reduction. Only a parent the base does not contain is somebody else's work
/// that the sample's diff must not claim; the merge's first parent is the candidate it delivered.
async fn reduce_merge(
    workspace: &Path,
    head: &str,
    base: &str,
) -> Result<(String, Vec<String>), String> {
    let line = config::git_command(workspace, &["rev-list", "--parents", "-n", "1", head]).await?;
    let mut fields = line.split_whitespace();
    if fields.next() != Some(head) {
        return Err(format!(
            "git described commit {head} as a different revision"
        ));
    }
    let Some(first) = fields.next() else {
        return Ok((head.to_owned(), Vec::new()));
    };
    let mut merged = Vec::new();
    for parent in fields {
        match config::git_succeeds(workspace, &["merge-base", "--is-ancestor", parent, base]).await
        {
            Ok(true) => {}
            Ok(false) => merged.push(parent.to_owned()),
            Err(error) => {
                return Err(format!(
                    "cannot check whether merged parent {parent} is part of the arm base revision \
                     {base}: {error}"
                ));
            }
        }
    }
    if merged.is_empty() {
        return Ok((head.to_owned(), merged));
    }
    Ok((first.to_owned(), merged))
}

/// Resolve the delivered head to a local commit, fetching it when this checkout does not hold it.
///
/// A delivery runs on the target, so the eval checkout often has never seen the revision it
/// published. The sample's own branch is pushed to `origin`, and a review's head is also reachable
/// as `refs/pull/<id>/head`; either fetch makes the revision available without moving any ref.
async fn resolve_head(
    workspace: &Path,
    head: &str,
    pull_request: Option<&str>,
) -> Result<String, String> {
    if let Some(commit) = resolve_commit(workspace, head).await {
        return Ok(commit);
    }
    let fetch_error = config::git_command(
        workspace,
        &[
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "--no-write-fetch-head",
            "origin",
            head,
        ],
    )
    .await
    .err();
    if let Some(commit) = resolve_commit(workspace, head).await {
        return Ok(commit);
    }
    if let Some(id) =
        pull_request.filter(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
    {
        let reference = format!("refs/pull/{id}/head");
        config::git_command(
            workspace,
            &[
                "fetch",
                "--quiet",
                "--no-tags",
                "--no-recurse-submodules",
                "origin",
                &reference,
            ],
        )
        .await
        .map_err(|error| {
            format!(
                "cannot fetch the delivered head revision {head} from origin as {reference}: \
                 {error}"
            )
        })?;
        if let Some(commit) = resolve_commit(workspace, "FETCH_HEAD").await {
            if commit == head {
                return Ok(commit);
            }
            return Err(format!(
                "the pull request {id} head is {commit}, not the recorded delivered head revision \
                 {head}"
            ));
        }
        return Err(format!(
            "cannot resolve the pull request {id} head {head} after fetching {reference}"
        ));
    }
    Err(format!(
        "cannot fetch the delivered head revision {head} from origin: {}",
        fetch_error.unwrap_or_else(|| {
            "the fetch succeeded but the revision is still missing".to_owned()
        })
    ))
}

/// The commit one revision names, when this checkout can already see it.
async fn resolve_commit(workspace: &Path, revision: &str) -> Option<String> {
    let reference = format!("{revision}^{{commit}}");
    let output = config::git_command(workspace, &["rev-parse", "--verify", "--quiet", &reference])
        .await
        .ok()?;
    let commit = output.trim().to_owned();
    config::is_object_id(&commit).then_some(commit)
}
