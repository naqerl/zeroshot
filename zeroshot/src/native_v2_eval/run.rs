//! Artifacts and aggregation for one `eval run`.
//!
//! A run publishes one directory per sample beneath a fresh stamp directory:
//!
//! ```text
//! runs/<slug>/<stamp>/resume.json
//! runs/<slug>/<stamp>/<arm>-<sample>/input.json
//! runs/<slug>/<stamp>/<arm>-<sample>/source.json
//! runs/<slug>/<stamp>/<arm>-<sample>/result.json
//! runs/<slug>/<stamp>/<arm>-<sample>/judge/input.json
//! runs/<slug>/<stamp>/<arm>-<sample>/judge/result.json
//! runs/<slug>/<stamp>/graph.json
//! runs/<slug>/<stamp>/runtime.json
//! runs/<slug>/<stamp>/prices.json
//! runs/<slug>/<stamp>/report.md
//! runs/<slug>/summary.json
//! ```
//!
//! Sample evidence is written once: a new pass gets its own stamp directory, so earlier evidence is
//! never replaced. Three documents are derived and therefore replaced atomically as the pass
//! advances. `report.md` and `summary.json` are regenerated from the samples' evidence, and
//! `resume.json` is the one mutable record of which stage of each sample was already submitted, so a
//! pass that dies between a receipt and its evidence continues at that run instead of submitting it
//! again.
//!
//! The types here are the artifact schema; [`crate::native_v2_cli::execution::eval`] owns the
//! submission, polling, and file publication that fills them.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use openengine_cluster_protocol::{NodeRuntimeBinding, SourceBranchId, TokenCount, TokenUsage};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::config::ArmSource;
use super::pricing::PricingSnapshot;
use super::{EvalArm, EvalCriterion, EvalDocument, EvalEfficiency, EvalError};

/// File name of the input a sample was submitted with.
pub(crate) const INPUT_ARTIFACT: &str = "input.json";
/// File name of the exact source a sample was pinned to.
pub(crate) const SOURCE_ARTIFACT: &str = "source.json";
/// File name of the bounded terminal status a sample run settled at.
pub(crate) const RESULT_ARTIFACT: &str = "result.json";
/// Directory holding the judge's own input and result.
pub(crate) const JUDGE_DIRECTORY: &str = "judge";
/// File name of the repository range and traits handed to the judge.
pub(crate) const JUDGE_INPUT_ARTIFACT: &str = "input.json";
/// File name of the judge's verdicts.
pub(crate) const JUDGE_RESULT_ARTIFACT: &str = "result.json";
/// File name of the expanded sample graph, kept beside the evidence for replay.
pub(crate) const GRAPH_ARTIFACT: &str = "graph.json";
/// File name of the expanded sample runtime, kept beside the evidence for replay.
pub(crate) const RUNTIME_ARTIFACT: &str = "runtime.json";
/// File name of the rendered human-readable report.
pub(crate) const REPORT_ARTIFACT: &str = "report.md";
/// File name of the aggregate the store keeps for the newest run.
pub(crate) const SUMMARY_ARTIFACT: &str = "summary.json";
/// File name of the prices this stamp's samples were costed at.
pub(crate) const PRICING_ARTIFACT: &str = "prices.json";
/// File name of the journal that makes a stamp resumable.
pub(crate) const RESUME_ARTIFACT: &str = "resume.json";

/// Why a stage is recorded as failed when the target no longer has its run.
pub(crate) const VANISHED_REASON: &str = "the recorded run no longer exists on the target";

/// Phrase a reason uses when the sample had no change in evidence.
///
/// The judge is told to write it, and an earlier stamp's placeholder carries it too, so both read
/// as "nothing was measured" instead of as a judged failure.
pub(crate) const NO_EVIDENCE_PREFIX: &str = "no evidence: ";
/// How many distinct unmeasured reasons one arm's note repeats before it counts the rest.
const MAX_NOTE_CAUSES: usize = 4;

/// Longest verdict reason kept, so one judge cannot paste a diff or a log into the summary.
pub(crate) const MAX_REASON_CHARS: usize = 400;

/// Openings that mean a reason contains pasted command output rather than an explanation.
const PASTED_EVIDENCE_MARKERS: &[&str] = &["\ndiff --git ", "\n@@ ", "\n+++ b/", "\n--- a/"];

/// One trait's verdict, as the judge graph returns it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Verdict {
    pub id: String,
    pub pass: bool,
    pub reason: String,
    /// Exit code the judge observed for this criterion's command.
    ///
    /// Only a criterion that declares a command has one, and there it is the evidence: the
    /// reduction derives the pass from it and records a criterion with no code as unmeasured. The
    /// judge never reports a code for a criterion it decided by reading the change, so a code that
    /// arrives for one is dropped rather than scored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

/// The complete input of one judge run.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JudgeInput {
    /// The task the judged sample was asked to do.
    pub task: String,
    /// The eval's criteria as the judge graph's `traits` string.
    pub traits: String,
    /// The repository the platform checked out at `tip_revision`.
    ///
    /// It names what the judge can open there rather than a directory on the machine that submitted
    /// the run, which the judge could never reach. The value is the run's target branch, so it says
    /// which repository and base branch the range was compared against; the judged change itself is
    /// always `base_revision..tip_revision`, not the branch tip.
    pub repository: String,
    /// The revision the sample started from; the comparison's left side.
    pub base_revision: String,
    /// The revision the sample delivered; the comparison's right side.
    pub tip_revision: String,
}

/// How one sample run settled.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SampleStatus {
    Succeeded,
    Failed,
}

/// The recorded result of one sample run.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SampleResult {
    pub run_id: String,
    pub status: SampleStatus,
    /// Recorded terminal output; absent when the run failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// Terminal failure reason; absent when the run succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Time from claiming this run to observing its terminal record.
    ///
    /// Absent for evidence recorded before a pass measured time, and for a run that vanished
    /// without a terminal record. An eval therefore reports it as unknown rather than as zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Run-wide provider usage the terminal status reported, judge runs excluded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
}

/// The recorded result of one judge run.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct JudgeResult {
    pub run_id: String,
    pub status: SampleStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verdicts: Vec<Verdict>,
    /// Every attempt this pass made, in order, so a retried judge keeps its history.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attempts: Vec<JudgeAttempt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// One judge attempt's settled identity and outcome.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct JudgeAttempt {
    /// The platform run that made the attempt.
    pub run_id: String,
    pub status: SampleStatus,
    /// Why the attempt could not answer, when it could not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The delivery one sample recorded and the range its judge read.
///
/// The delivery fields are the sample's own recorded receipt, carried into the aggregate so a
/// reader of `summary.json` alone can find the review and the revision a sample published. The
/// base and tip are the range the judge read, so they say which change it was given.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Delivery {
    /// The revision the sample's delivery published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_revision: Option<String>,
    /// The pull request that received the delivery, when it opened one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request_id: Option<String>,
    /// The review's public URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// The review's public commit URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_url: Option<String>,
    /// The revision the sample was pinned to, which begins the range the judge reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_revision: Option<String>,
    /// The revision the sample delivered, which is where the judge was launched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tip_revision: Option<String>,
}

impl Delivery {
    /// Read the delivery receipt a sample's terminal output records.
    ///
    /// Only a receipt that names a head revision carries delivery evidence. The judge reads the
    /// range this receipt names, so the report never has to invent provenance: it records the base
    /// the sample started from and the head it published.
    ///
    /// The receipt names no base of its own, because delivery may have integrated the target before
    /// publishing and does not report that merged revision. The arm's pin is therefore the only base
    /// the record can prove, and it is what the aggregate records rather than a guessed one.
    pub(crate) fn recorded(output: &Value) -> Option<Self> {
        let head = output
            .get("headRevision")
            .or_else(|| output.get("delivery")?.get("headRevision"))?;
        let head = head.as_str()?.trim();
        if head.is_empty() {
            return None;
        }
        let links = output.get("links");
        Some(Self {
            head_revision: Some(head.to_owned()),
            base_revision: None,
            pull_request_id: string_field(output, "pullRequestId"),
            url: links.and_then(|links| string_field(links, "url")),
            commit_url: links.and_then(|links| string_field(links, "commitUrl")),
            ..Self::default()
        })
    }

    /// Keep the record when it says anything about the change the sample was judged on.
    ///
    /// A sample with no receipt still records the base it started from, so the aggregate can name
    /// the revision the judge inspected without pretending a delivery happened.
    fn evidence(self) -> Option<Self> {
        (self.head_revision.is_some()
            || self.pull_request_id.is_some()
            || self.base_revision.is_some()
            || self.tip_revision.is_some())
        .then_some(self)
    }
}

fn string_field(value: &Value, field: &str) -> Option<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// One sample's contribution to the aggregate.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SampleSummary {
    pub arm: String,
    pub sample: u32,
    pub run_id: String,
    pub source: ArmSource,
    /// The branch this sample's delivery targets, which no other sample shares.
    ///
    /// It is the aggregate's copy of the branch an older `source.json` may predate, so a reader of
    /// `summary.json` alone can still find the work this sample delivered, and clean the branches
    /// up once the stamp is no longer needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_branch: Option<SourceBranchId>,
    /// The delivery this sample recorded and the change its judge read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    pub status: SampleStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verdicts: Vec<Verdict>,
    /// The criteria this sample could not measure, with the capability each needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmeasured: Vec<Unmeasured>,
    /// This sample's weighted pass rate; absent when it recorded no verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    /// Time from claiming this sample's run to observing its terminal record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Run-wide provider usage this sample reported, so cost can be priced from it later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    /// Cost in US dollars at this stamp's recorded prices; absent when it cannot be priced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
}

/// Per-arm totals computed from the recorded evidence.
///
/// The raw counts keep their all-sample meaning, so a reader can always see how much of the arm
/// they were computed from. `score` and `scoreMedian` describe every sample that recorded a
/// verdict, while `measured` counts the samples that also recorded time and `priced` the samples
/// that also recorded cost. Those smaller populations are the ones the time, cost, token and
/// efficiency figures describe, and they are never mixed with the scored population.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ArmSummary {
    pub id: String,
    pub samples: u32,
    pub succeeded: u32,
    pub failed: u32,
    pub verdicts: u32,
    pub passed: u32,
    /// Criterion measurements this arm's samples could not make, counted per sample.
    ///
    /// A criterion that declares a command counts here when the judge recorded no exit code for
    /// it, so an unrun command is reported instead of scored as a failure.
    pub unmeasured: u32,
    /// Mean quality over every sample that recorded a verdict; absent when none did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    /// Median quality over the same samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_median: Option<f64>,
    /// Samples that recorded quality and time together.
    #[serde(default)]
    pub measured: u32,
    /// Mean duration in milliseconds over the measured samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms_mean: Option<f64>,
    /// Median duration in milliseconds over the measured samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms_median: Option<f64>,
    /// The one model identifier this arm ran, so a missing price can name it.
    ///
    /// Absent when the arm ran several models or none, which `models` distinguishes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The provider this arm's single `(provider, model)` pair ran.
    ///
    /// A model identifier is opaque, so an identifier the catalog lists once per provider cannot be
    /// priced without saying which provider's rate the arm actually paid; the unpriced note names
    /// this pair instead of printing every provider that offers the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Distinct provider and model pairs this arm's nodes named.
    ///
    /// A model identifier is opaque, so the same identifier under two providers is two rates. An
    /// arm that ran several is left unpriced instead of being priced at one of them.
    #[serde(default)]
    pub models: u32,
    /// Samples that recorded quality, time and cost together.
    #[serde(default)]
    pub priced: u32,
    /// Mean cost in US dollars over the priced samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd_mean: Option<f64>,
    /// Median cost in US dollars over the priced samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd_median: Option<f64>,
    /// Quality gained per unit of time and cost against the baseline; `1` is the baseline itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency_mean: Option<f64>,
    /// The same ratio over the median population.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency_median: Option<f64>,
    /// Samples that recorded quality, time and complete run-wide usage together.
    ///
    /// Usage is not a price: a sample whose model has no price still contributes its tokens, so this
    /// is the measured population narrowed by usage rather than by cost.
    #[serde(default)]
    pub tokens: u32,
    /// Mean token total over the samples that recorded one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_mean: Option<f64>,
    /// Median token total over the same samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_median: Option<f64>,
}

/// The aggregate one eval run publishes as `summary.json`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RunSummary {
    pub slug: String,
    pub stamp: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge: Option<String>,
    /// Arm every efficiency figure is normalized against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<String>,
    /// The prices this stamp costed its samples at; absent when no price was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pricing: Option<PricingSnapshot>,
    /// The exponents the efficiency figures were computed with.
    #[serde(default)]
    pub efficiency: EvalEfficiency,
    /// Declared criteria that carry a shell command.
    ///
    /// Recorded so a report states the command-exclusion rule only for an eval that has command
    /// criteria, and lists their exit codes only where they exist.
    #[serde(default)]
    pub command_criteria: u32,
    /// Catalog reference this eval declared for each runtime model identifier.
    ///
    /// Recorded beside the prices so the report names the mapping it priced instead of re-reading
    /// the eval document.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, String>,
    pub arms: Vec<ArmSummary>,
    pub samples: Vec<SampleSummary>,
    /// Whether the run stopped early, so it covers fewer samples than the eval's `runsPerArm`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted: bool,
}

/// The directory that holds one sample's artifacts.
pub(crate) fn sample_directory(stamp: &Path, arm: &str, sample: u32) -> PathBuf {
    stamp.join(format!("{arm}-{sample}"))
}

/// Create a fresh stamp directory beneath `runs_root`.
///
/// The name is the current time in milliseconds, which sorts by run, and a suffix only when that
/// name is already taken. Creation is exclusive, so two runs can never share a stamp and overwrite
/// each other's write-once artifacts.
pub(crate) fn create_stamp(runs_root: &Path, now: SystemTime) -> Result<PathBuf, EvalError> {
    fs::create_dir_all(runs_root).map_err(|source| EvalError::Io {
        path: runs_root.to_path_buf(),
        source,
    })?;
    let millis = now
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis());
    let mut problem = None;
    for attempt in 0..64u32 {
        let name = if attempt == 0 {
            format!("{millis:013}")
        } else {
            format!("{millis:013}-{attempt}")
        };
        let path = runs_root.join(name.clone());
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
                problem = Some(source);
            }
            Err(source) => {
                return Err(EvalError::Io { path, source });
            }
        }
    }
    Err(EvalError::Io {
        path: runs_root.to_path_buf(),
        source: problem.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "stamp directory is unavailable",
            )
        }),
    })
}

/// Whether `stamp` already holds evidence, so it cannot be adopted as an empty stamp.
pub(crate) fn stamp_has_evidence(stamp: &Path, document: &EvalDocument) -> Result<bool, EvalError> {
    if stamp.join(REPORT_ARTIFACT).is_file() {
        return Ok(true);
    }
    for arm in &document.arms {
        for sample in 0..document.runs_per_arm {
            let directory = sample_directory(stamp, &arm.id, sample);
            if directory.join(RESULT_ARTIFACT).is_file()
                || directory
                    .join(JUDGE_DIRECTORY)
                    .join(JUDGE_RESULT_ARTIFACT)
                    .is_file()
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// One stage of a sample, which is what the journal records progress for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunStage {
    /// The sample's own run.
    Sample,
    /// The judge run of a sample that delivered output.
    Judge,
}

/// The stage of one sample, which is what the journal records progress for.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StageId<'a> {
    pub arm: &'a str,
    pub sample: u32,
    pub stage: RunStage,
}

/// The run one sample stage was last submitted as.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ResumeSample {
    pub arm: String,
    pub sample: u32,
    pub stage: RunStage,
    /// Submission attempt of [`Self::stage`], starting at one.
    pub attempt: u32,
    /// Latest sample-stage attempt, retained when the journal moves on to the judge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_attempt: Option<u32>,
    /// Latest judge-stage attempt, retained when a retry moves back to the sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_attempt: Option<u32>,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<u64>,
    /// Whether the recorded stage can never settle because its run vanished.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub failed: bool,
    /// A stage whose recorded failure `--retry-failed` already retired.
    ///
    /// The canonical result is gone while this marker remains, so a resumed pass cannot mistake
    /// the retired run for one that still has evidence to poll: it measures the stage again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired: Option<RunStage>,
}

impl ResumeSample {
    /// The latest attempt of one stage, including one the journal has since moved past.
    fn attempt_of(&self, stage: RunStage) -> u32 {
        let recorded = match stage {
            RunStage::Sample => self.sample_attempt,
            RunStage::Judge => self.judge_attempt,
        };
        recorded
            .into_iter()
            .chain((self.stage == stage).then_some(self.attempt))
            .max()
            .unwrap_or(0)
    }

    /// Keep the latest attempt of both stages while a claim replaces the current one.
    fn attempts(&self) -> (Option<u32>, Option<u32>) {
        let sample = if self.stage == RunStage::Sample {
            Some(self.attempt).max(self.sample_attempt)
        } else {
            self.sample_attempt
        };
        let judge = if self.stage == RunStage::Judge {
            Some(self.attempt).max(self.judge_attempt)
        } else {
            self.judge_attempt
        };
        (sample, judge)
    }
}

/// The facts a stamp was created with, so a resumed pass cannot measure something else.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct StampPin {
    pub document_sha256: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge: Option<String>,
    pub runs_per_arm: u32,
    pub arms: Vec<StampArm>,
}

/// One arm's identity and exact revision, as the stamp was pinned to it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct StampArm {
    pub id: String,
    pub revision: String,
}

impl StampPin {
    /// Describe the first fact that no longer matches, or `None` when the stamp still applies.
    pub(crate) fn difference(&self, current: &Self) -> Option<String> {
        for arm in &self.arms {
            match current.arms.iter().find(|candidate| candidate.id == arm.id) {
                Some(candidate) if candidate.revision != arm.revision => {
                    return Some(format!(
                        "arm {:?} moved from {} to {}",
                        arm.id, arm.revision, candidate.revision
                    ));
                }
                Some(_) => {}
                None => return Some(format!("arm {:?} was removed", arm.id)),
            }
        }
        for candidate in &current.arms {
            if !self.arms.iter().any(|arm| arm.id == candidate.id) {
                return Some(format!("arm {:?} was added", candidate.id));
            }
        }
        if self.target != current.target {
            return Some(format!(
                "target moved from {:?} to {:?}",
                self.target, current.target
            ));
        }
        if self.judge != current.judge {
            return Some(format!(
                "judge moved from {:?} to {:?}",
                self.judge, current.judge
            ));
        }
        if self.runs_per_arm != current.runs_per_arm {
            return Some(format!(
                "runsPerArm moved from {} to {}",
                self.runs_per_arm, current.runs_per_arm
            ));
        }
        if self.document_sha256 != current.document_sha256 {
            return Some(format!(
                "the eval document changed from {} to {}",
                self.document_sha256, current.document_sha256
            ));
        }
        None
    }
}

/// The mutable record of which sample stages a stamp already submitted.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ResumeJournal {
    pub pin: StampPin,
    #[serde(default)]
    pub samples: Vec<ResumeSample>,
}

impl ResumeJournal {
    pub(crate) fn new(pin: StampPin) -> Self {
        Self {
            pin,
            samples: Vec::new(),
        }
    }

    pub(crate) fn path(stamp: &Path) -> PathBuf {
        stamp.join(RESUME_ARTIFACT)
    }

    /// Read one stamp's journal; `None` when the stamp has none yet.
    pub(crate) fn load(stamp: &Path) -> Result<Option<Self>, EvalError> {
        read_result(&Self::path(stamp))
    }

    /// Replace the journal atomically, so a dying pass leaves either record readable.
    pub(crate) fn save(&self, stamp: &Path) -> Result<(), EvalError> {
        replace_json(&Self::path(stamp), self)
    }

    fn entry(&self, arm: &str, sample: u32) -> Option<&ResumeSample> {
        self.samples
            .iter()
            .find(|entry| entry.arm == arm && entry.sample == sample)
    }

    fn entry_mut(&mut self, arm: &str, sample: u32) -> Option<&mut ResumeSample> {
        self.samples
            .iter_mut()
            .find(|entry| entry.arm == arm && entry.sample == sample)
    }

    /// The stage whose run this stamp already recorded for one sample.
    pub(crate) fn recorded(&self, arm: &str, sample: u32) -> Option<(RunStage, &str)> {
        self.entry(arm, sample)
            .map(|entry| (entry.stage, entry.run_id.as_str()))
    }

    /// How many times one stage of a sample was submitted; zero when it never was.
    pub(crate) fn attempt(&self, arm: &str, sample: u32, stage: RunStage) -> u32 {
        self.entry(arm, sample)
            .map_or(0, |entry| entry.attempt_of(stage))
    }

    /// The stage of this sample whose recorded failure was retired for a retry.
    pub(crate) fn retired(&self, arm: &str, sample: u32) -> Option<RunStage> {
        self.entry(arm, sample)
            .and_then(|entry| entry.retired.filter(|stage| *stage == entry.stage))
    }

    /// Record that the current stage's failure is retired, before its result is removed.
    ///
    /// Writing this before the result means an interrupted retry leaves either the old result or
    /// this marker, never neither: a resumed pass then submits the retry instead of adopting the
    /// run whose evidence was intentionally discarded.
    pub(crate) fn retire(&mut self, arm: &str, sample: u32, stage: RunStage) {
        if let Some(entry) = self.entry_mut(arm, sample) {
            if entry.stage == stage {
                entry.retired = Some(stage);
            }
        }
    }

    /// Record that one stage was submitted, returning the attempt it was submitted as.
    pub(crate) fn claim(&mut self, stage: StageId<'_>, run_id: &str, at: SystemTime) -> u32 {
        let arm = stage.arm;
        let sample = stage.sample;
        let attempt = self.attempt(arm, sample, stage.stage).saturating_add(1);
        let (sample_attempt, judge_attempt) = self
            .entry(arm, sample)
            .map_or((None, None), ResumeSample::attempts);
        let entry = ResumeSample {
            arm: arm.to_owned(),
            sample,
            stage: stage.stage,
            attempt,
            sample_attempt: (stage.stage == RunStage::Sample)
                .then_some(attempt)
                .or(sample_attempt),
            judge_attempt: (stage.stage == RunStage::Judge)
                .then_some(attempt)
                .or(judge_attempt),
            run_id: run_id.to_owned(),
            submitted_at: Some(millis(at)),
            settled_at: None,
            failed: false,
            retired: None,
        };
        match self.entry_mut(arm, sample) {
            Some(recorded) => *recorded = entry,
            None => self.samples.push(entry),
        }
        attempt
    }

    /// Record that the sample's current stage settled.
    ///
    /// The first observation wins, so rereading an already settled run in a later pass cannot
    /// move the moment the measurement ended.
    pub(crate) fn settle(&mut self, arm: &str, sample: u32, at: SystemTime) {
        let at = millis(at);
        if let Some(entry) = self.entry_mut(arm, sample) {
            if entry.settled_at.is_none() {
                entry.settled_at = Some(at);
            }
            entry.failed = false;
            entry.retired = None;
        }
    }

    /// How long the current stage took, from claiming it to observing it settle.
    ///
    /// `None` while the journal cannot show both moments, so an unmeasured stage stays unknown
    /// instead of being reported as an instant run.
    pub(crate) fn elapsed_ms(&self, arm: &str, sample: u32) -> Option<u64> {
        let entry = self.entry(arm, sample)?;
        Some(entry.settled_at?.saturating_sub(entry.submitted_at?))
    }

    /// Record that the sample's current stage can never settle because its run vanished.
    pub(crate) fn fail(&mut self, arm: &str, sample: u32, at: SystemTime) {
        if let Some(entry) = self.entry_mut(arm, sample) {
            entry.settled_at = Some(millis(at));
            entry.failed = true;
            entry.retired = None;
        }
    }
}

fn millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
    })
}

/// Pin the facts of this pass, so a later pass can prove it continues the same measurement.
pub(crate) fn stamp_pin(
    document: &EvalDocument,
    target: &str,
    sources: &std::collections::BTreeMap<String, ArmSource>,
) -> Result<StampPin, EvalError> {
    let arms = document
        .arms
        .iter()
        .map(|arm| {
            let source = sources.get(&arm.id).ok_or_else(|| {
                EvalError::Invalid(format!(
                    "eval {:?} arm {:?} has no resolved source",
                    document.slug, arm.id
                ))
            })?;
            // `arm_source` accepts only an exact commit, so the pin records the revision every
            // sample and every resume submits; there is no branch name for Git to resolve later.
            let selector = source
                .revision
                .as_ref()
                .map(|revision| revision.as_str())
                .ok_or_else(|| {
                    EvalError::Invalid(format!(
                        "eval {:?} arm {:?} resolved no exact revision to pin",
                        document.slug, arm.id
                    ))
                })?;
            Ok(StampArm {
                id: arm.id.clone(),
                revision: selector.to_owned(),
            })
        })
        .collect::<Result<Vec<_>, EvalError>>()?;
    let document_sha256 = document_digest(document)?;
    Ok(StampPin {
        document_sha256,
        target: target.to_owned(),
        judge: document.judge.as_ref().map(|judge| judge.template.clone()),
        runs_per_arm: document.runs_per_arm,
        arms,
    })
}

/// Digest the exact stored document, independent of its file's formatting.
pub(crate) fn document_digest(document: &EvalDocument) -> Result<String, EvalError> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(document)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// One criterion the eval recorded as unmeasured, and the capability it would have needed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Unmeasured {
    /// The criterion that was never measured.
    pub id: String,
    /// Why it could not be: `no evidence: ...` plus the missing capability.
    pub reason: String,
}

/// One sample's recorded evidence, as read back from its directory.
pub(crate) struct SampleEvidence {
    pub source: ArmSource,
    pub result: SampleResult,
    pub judge: Option<JudgeResult>,
    pub delivery: Option<Delivery>,
}

/// Whether a sample still owes a judge result before its evidence is terminal.
fn owes_judge(document: &EvalDocument, result: &SampleResult) -> bool {
    document.judge.is_some() && result.status == SampleStatus::Succeeded && result.output.is_some()
}

/// Read one sample directory's evidence; `None` while the sample has no recorded result.
pub(crate) fn read_evidence(
    directory: &Path,
    document: &EvalDocument,
) -> Result<Option<SampleEvidence>, EvalError> {
    let Some(result) = read_result::<SampleResult>(&directory.join(RESULT_ARTIFACT))? else {
        return Ok(None);
    };
    let source = read_result::<ArmSource>(&directory.join(SOURCE_ARTIFACT))?.ok_or_else(|| {
        EvalError::Invalid(format!(
            "{} has a result but no recorded source",
            directory.display()
        ))
    })?;
    let judge = if owes_judge(document, &result) {
        read_result::<JudgeResult>(&directory.join(JUDGE_DIRECTORY).join(JUDGE_RESULT_ARTIFACT))?
    } else {
        None
    };
    let mut delivery = result
        .output
        .as_ref()
        .and_then(Delivery::recorded)
        .unwrap_or_default();
    // The judge reads `base..head`, so both sides of the comparison are recorded here and no patch
    // is copied to describe the change. A sample that published nothing still records the base it
    // was pinned to, so the aggregate never invents a range it never read.
    delivery.base_revision = delivery.base_revision.take().or_else(|| {
        source
            .revision
            .as_ref()
            .map(|revision| revision.as_str().to_owned())
    });
    delivery.tip_revision = delivery.head_revision.clone();
    let delivery = delivery.evidence();
    Ok(Some(SampleEvidence {
        source,
        result,
        judge,
        delivery,
    }))
}

fn terminal(document: &EvalDocument, evidence: &SampleEvidence) -> bool {
    !owes_judge(document, &evidence.result) || evidence.judge.is_some()
}

/// Whether a stamp still needs work, so a later pass should continue it rather than start anew.
pub(crate) fn stamp_incomplete(stamp: &Path, document: &EvalDocument) -> Result<bool, EvalError> {
    if !stamp.join(REPORT_ARTIFACT).is_file() {
        return Ok(true);
    }
    for arm in &document.arms {
        for sample in 0..document.runs_per_arm {
            let directory = sample_directory(stamp, &arm.id, sample);
            match read_evidence(&directory, document)? {
                Some(evidence) if terminal(document, &evidence) => {}
                _ => return Ok(true),
            }
        }
    }
    Ok(false)
}

/// Catalog the eval tests price against instead of fetching models.dev.
#[cfg(test)]
static TEST_CATALOG: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Use the test catalog, once per test process.
#[cfg(test)]
pub(crate) fn use_test_catalog() {
    TEST_CATALOG.get_or_init(|| r#"{"gpt-6.1-sol":{"input":1.0,"output":2.0}}"#.to_owned());
}

/// The prices this stamp costed its samples at.
///
/// A stamp fetches the catalog once and records what it found, so every later pass reduces the same
/// evidence to the same cost. A fetch that fails records nothing and leaves cost unmeasured; the
/// eval continues, and a later pass tries again.
pub(crate) async fn prices(
    document: &EvalDocument,
    stamp: &Path,
) -> Result<Option<PricingSnapshot>, EvalError> {
    let path = stamp.join(PRICING_ARTIFACT);
    if let Some(recorded) = read_result::<PricingSnapshot>(&path)? {
        return Ok(Some(recorded));
    }
    let pairs = document
        .arms
        .iter()
        .flat_map(arm_models)
        .collect::<BTreeSet<_>>();
    if pairs.is_empty() {
        return Ok(None);
    }
    let pricing = document.scoring.pricing.clone().unwrap_or_default();
    // Tests price from a catalog beside them so the eval gate never waits on models.dev; the
    // seam is compiled out of every real binary.
    #[cfg(test)]
    if let Some(body) = TEST_CATALOG.get() {
        let snapshot = match super::pricing::snapshot(
            pricing.source(),
            body.as_bytes(),
            &pricing.models,
            &pairs,
        ) {
            Ok(snapshot) => snapshot,
            Err(error) => super::pricing::failed(pricing.source(), error),
        };
        write_json_checked(&path, &snapshot)?;
        return Ok(Some(snapshot));
    }
    let snapshot = match super::pricing::fetch(pricing.source(), &pricing.models, &pairs).await {
        Ok(snapshot) => {
            // Only a readable catalog is recorded, so a failure stays retryable, but the
            // failure still reaches the report instead of silently reporting no cost.
            write_json_checked(&path, &snapshot)?;
            snapshot
        }
        Err(error) => super::pricing::failed(pricing.source(), error),
    };
    Ok(Some(snapshot))
}

/// Read every declared sample's evidence, reducing each exactly once in document order.
///
/// The returned flag is true when every declared sample reached terminal evidence, so a resumed
/// pass that fills the last gap reports a complete aggregate.
pub(crate) fn summary_from_evidence(
    document: &EvalDocument,
    stamp: &Path,
) -> Result<(Vec<SampleSummary>, bool), EvalError> {
    let mut samples = Vec::new();
    let mut complete = true;
    for arm in &document.arms {
        for sample in 0..document.runs_per_arm {
            let directory = sample_directory(stamp, &arm.id, sample);
            let Some(evidence) = read_evidence(&directory, document)? else {
                complete = false;
                continue;
            };
            complete &= terminal(document, &evidence);
            samples.push(sample_summary(document, arm, sample, evidence));
        }
    }
    Ok((samples, complete))
}

/// Reduce one sample's evidence to its aggregate entry.
///
/// This is the one reduction both a live pass and a regenerated aggregate use, so a resumed stamp
/// reports the same numbers as the pass that recorded it.
pub(crate) fn sample_summary(
    document: &EvalDocument,
    arm: &EvalArm,
    sample: u32,
    evidence: SampleEvidence,
) -> SampleSummary {
    let SampleEvidence {
        source,
        result,
        judge,
        delivery,
    } = evidence;
    let mut status = result.status;
    let mut reason = result.reason.clone();
    let judged = judged_criteria(document);
    let mut verdicts = Vec::new();
    if let Some(mut judge) = judge {
        normalize_judge(&mut judge, &judged);
        verdicts = judge.verdicts;
        if judge.status == SampleStatus::Failed && !judged.is_empty() {
            // The judge is part of the measurement: a failed judge is a failed sample, not a
            // success that merely lacks verdicts.
            status = SampleStatus::Failed;
            reason = Some(format!(
                "judge run {} failed: {}",
                judge.run_id,
                judge.reason.as_deref().unwrap_or("it recorded no verdicts")
            ));
        }
    }
    // A sample that delivered no head revision has no commit range for a judge to read, so every
    // criterion the judge would decide records its own missing-evidence reason rather than a score
    // the judge never gave.
    let mut unmeasured = Vec::new();
    if document.judge.is_some()
        && delivery
            .as_ref()
            .and_then(|d| d.tip_revision.as_ref())
            .is_none()
    {
        for criterion in &judged {
            let command = criterion
                .command
                .as_deref()
                .map_or_else(String::new, |command| {
                    format!(", whose command {command:?} was therefore not run")
                });
            unmeasured.push(Unmeasured {
                id: criterion.id.clone(),
                reason: format!(
                    "{NO_EVIDENCE_PREFIX}the sample delivered no head revision, so its judge had \
                     no commit range to read for {:?}{command}",
                    criterion.id
                ),
            });
        }
    }
    // The command criteria are the judge's to run, so their outcome comes from the exit code it
    // recorded. A command that recorded none is unmeasured: it cannot pass, and scoring it as a
    // failure would blame the sample for evidence the eval never obtained.
    let (verdicts, command_unmeasured) = measured_outcomes(&judged, verdicts);
    for entry in command_unmeasured {
        if !unmeasured.iter().any(|existing| existing.id == entry.id) {
            unmeasured.push(entry);
        }
    }
    let score = {
        let recorded = verdicts.iter().collect::<Vec<_>>();
        weighted_score(&judged, &recorded, &unmeasured)
    };
    SampleSummary {
        arm: arm.id.clone(),
        sample,
        run_id: result.run_id,
        target_branch: source.target_branch.clone(),
        delivery,
        source,
        status,
        reason,
        verdicts,
        unmeasured,
        score,
        duration_ms: result.duration_ms,
        usage: result.usage,
        // Pricing happens once for the whole stamp, so the per-sample reduction stays the same
        // whether the samples were just measured or are being re-read by a later pass.
        cost_usd: None,
    }
}

/// Phrases with which a judge reports that it had no evidence to judge, lowercased.
///
/// They are fixed rather than inferred: a pass whose reason says the change was unavailable, or
/// that a gate it needed never ran, is a contradiction, and scoring it as a pass rewards a judge
/// for never looking. A reason can name the missing evidence anywhere, because a judge often
/// describes the trait before admitting what it could not check.
const NO_EVIDENCE_PHRASES: &[&str] = &[
    // The change itself was missing or unreadable.
    "no evidence",
    "no diff",
    "no patch",
    "no change",
    "no delivered change",
    "missing evidence",
    "missing diff",
    "missing patch",
    "not provided",
    "not available",
    "unavailable",
    "insufficient evidence",
    "nothing to review",
    "nothing to judge",
    "could not be completed",
    "could not be reviewed",
    "could not be verified",
    "could not review",
    "could not verify",
    "cannot be completed",
    "cannot be reviewed",
    "cannot be verified",
    "cannot review",
    "cannot verify",
    "unable to review",
    "unable to verify",
    // A gate, test, build, install, lint, command or CI did not run, or could not run, so the
    // evidence it would have produced does not exist.
    "did not run",
    "did not execute",
    "did not complete",
    "was not run",
    "was not executed",
    "was not completed",
    "gate not run",
    "never ran",
    "not run",
    "not executed",
    "not completed",
    "skipped",
    "could not run",
    "could not execute",
    "could not complete",
    "cannot run",
    "cannot execute",
    "cannot complete",
    "unable to run",
    "unable to execute",
];

/// Fail a judge that reported no verdict, so recording it cannot report an unscored sample.
///
/// A command criterion is decided only by the exit code the judge recorded for it, because the code
/// is the evidence an eval asks for and no description of the change can stand in for it. Any other
/// trait's pass whose own reason says the evidence was unavailable is downgraded once: the trait did
/// not pass, and the reason keeps the same `no evidence: ` prefix the judge's input used so the
/// aggregate distinguishes an unavailable change from a judged failure. A judge that recorded no
/// verdicts keeps the existing failure, which is not a downgrade.
pub(crate) fn normalize_judge(judge: &mut JudgeResult, criteria: &[EvalCriterion]) {
    if judge.status == SampleStatus::Succeeded && judge.verdicts.is_empty() {
        judge.status = SampleStatus::Failed;
        judge.reason = Some("it recorded no verdicts".to_owned());
    }
    for verdict in &mut judge.verdicts {
        let command = criteria
            .iter()
            .find(|criterion| criterion.id == verdict.id)
            .and_then(|criterion| criterion.command.as_deref());
        match command {
            Some(command) => decide_by_exit_code(verdict, command),
            None => {
                // A code for a criterion that declares no command is evidence of nothing the eval
                // asked for, so it is dropped instead of scored.
                verdict.exit_code = None;
                if verdict.pass && reports_no_evidence(&verdict.reason) {
                    verdict.pass = false;
                    let reason = verdict.reason.trim_start();
                    if !reason.starts_with(NO_EVIDENCE_PREFIX) {
                        verdict.reason = format!("{NO_EVIDENCE_PREFIX}{reason}");
                    }
                }
            }
        }
        verdict.reason = bound_reason(&verdict.reason);
    }
}

/// Reduce one command criterion's verdict to the exit code the judge recorded.
///
/// A zero code passes and any other code fails, and the reason names the command and its code so a
/// reader can tell a measured fail from an unmeasured criterion. A verdict that recorded no code
/// measured nothing: it is left as a non-pass here, and the sample reduction records the criterion
/// as unmeasured rather than scoring it as a failure.
///
/// The reduction runs again whenever the report is regenerated from recorded evidence, so it reads
/// the reason it wrote itself rather than appending to it.
fn decide_by_exit_code(verdict: &mut Verdict, command: &str) {
    let Some(code) = verdict.exit_code else {
        verdict.pass = false;
        return;
    };
    verdict.pass = code == 0;
    let evidence = format!("command {command:?} exited {code}");
    let stated = verdict.reason.trim();
    // Prose that already follows this evidence is kept as it is, so reducing an already reduced
    // verdict changes nothing.
    let detail = stated
        .strip_prefix(&evidence)
        .map_or(stated, |rest| rest.trim_start_matches(':').trim());
    // A pass has no story beyond the zero code, and prose that denies the code cannot stand beside
    // it; a fail keeps the judge's account of what its run showed.
    verdict.reason = if code == 0 || detail.is_empty() || reports_no_evidence(detail) {
        evidence
    } else {
        format!("{evidence}: {detail}")
    };
}

/// Split one sample's verdicts into what its commands measured and what they left unmeasured.
///
/// A command criterion belongs in exactly one of the two lists. It is measured only when its
/// verdict recorded an exit code; a verdict without one, and a criterion the judge never answered,
/// are unmeasured, with a reason that names the command and repeats the obstacle the judge stated.
fn measured_outcomes(
    criteria: &[EvalCriterion],
    verdicts: Vec<Verdict>,
) -> (Vec<Verdict>, Vec<Unmeasured>) {
    let mut measured = Vec::with_capacity(verdicts.len());
    let mut unmeasured = Vec::new();
    let mut answered = BTreeSet::new();
    for verdict in verdicts {
        let command = criteria
            .iter()
            .find(|criterion| criterion.id == verdict.id)
            .and_then(|criterion| criterion.command.as_deref());
        answered.insert(verdict.id.clone());
        match command {
            Some(command) if verdict.exit_code.is_none() => unmeasured.push(Unmeasured {
                id: verdict.id.clone(),
                reason: format!(
                    "{NO_EVIDENCE_PREFIX}the judge recorded no exit code for the command \
                     {command:?} of criterion {:?}, so it measured nothing: {}",
                    verdict.id,
                    obstacle(&verdict.reason)
                ),
            }),
            _ => measured.push(verdict),
        }
    }
    // A command criterion the judge never answered was not run either, so it is unmeasured by the
    // same rule rather than silently counting as not passed.
    for criterion in criteria {
        let Some(command) = criterion.command.as_deref() else {
            continue;
        };
        if answered.contains(&criterion.id) {
            continue;
        }
        unmeasured.push(Unmeasured {
            id: criterion.id.clone(),
            reason: format!(
                "{NO_EVIDENCE_PREFIX}the judge recorded no verdict for the command {command:?} \
                 of criterion {:?}, so it was not run",
                criterion.id
            ),
        });
    }
    debug_assert!(
        measured
            .iter()
            .all(|verdict| !unmeasured.iter().any(|entry| entry.id == verdict.id)),
        "a measured criterion is never also reported as unmeasured"
    );
    (measured, unmeasured)
}

/// The obstacle a judge stated for a command it could not run, bounded and never empty.
fn obstacle(reason: &str) -> String {
    let stated = reason.trim();
    if stated.is_empty() {
        "the judge gave no reason".to_owned()
    } else {
        bound_reason(stated)
    }
}

/// Bound one verdict's reason, so a judge cannot turn the summary into a transcript.
///
/// Pasted command output is cut at its first marker and named, and an over-long explanation is
/// truncated on a character boundary; the `no evidence: ` prefix survives both because it is a
/// prefix rather than the length being kept.
fn bound_reason(reason: &str) -> String {
    let mut reason = reason.trim().to_owned();
    if let Some(cut) = PASTED_EVIDENCE_MARKERS
        .iter()
        .filter_map(|marker| reason.find(marker))
        .min()
    {
        reason.truncate(cut);
        reason.push_str(" … [pasted output removed]");
    }
    if reason.chars().count() > MAX_REASON_CHARS {
        reason = reason.chars().take(MAX_REASON_CHARS).collect();
        reason.push('…');
    }
    reason
}

fn reports_no_evidence(reason: &str) -> bool {
    let reason = reason.to_lowercase();
    NO_EVIDENCE_PHRASES
        .iter()
        .any(|phrase| reason.contains(phrase))
}

/// Read one JSON artifact; `None` when it was never published.
pub(crate) fn read_result<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, EvalError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(EvalError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|error| {
        EvalError::Invalid(format!(
            "{} is not valid eval evidence: {error}",
            path.display()
        ))
    })
}

/// Publish one JSON artifact once, or prove the existing bytes are what this pass would write.
///
/// A resumed pass reuses the evidence an earlier pass published, so a stamp directory always
/// describes exactly one submission: the same input, source, graph and runtime bytes, or a named
/// refusal instead of two contradictory records.
pub(crate) fn write_json_checked(
    destination: &Path,
    value: &impl Serialize,
) -> Result<(), EvalError> {
    let bytes = json_bytes(value)?;
    match fs::read(destination) {
        Ok(existing) if existing == bytes => Ok(()),
        Ok(_) => Err(EvalError::Invalid(format!(
            "{} does not match the evidence this run would write",
            destination.display()
        ))),
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            super::write_once(destination, &bytes)
        }
        Err(source) => Err(EvalError::Io {
            path: destination.to_path_buf(),
            source,
        }),
    }
}

/// Replace one derived text artifact atomically.
pub(crate) fn replace_text(destination: &Path, text: &str) -> Result<(), EvalError> {
    super::write_replacing(destination, text.as_bytes())
}

/// Keep a failed stage result under its attempt, then remove it from the canonical path.
///
/// The copy is published before the canonical file is removed, so an interruption leaves both
/// readable and retiring the same evidence again simply replaces the copy.
pub(crate) fn retire_result(result: &Path, attempt: u32) -> Result<(), EvalError> {
    let destination = result.with_file_name(format!("result.failed-{attempt}.json"));
    let bytes = fs::read(result).map_err(|source| EvalError::Io {
        path: result.to_path_buf(),
        source,
    })?;
    super::write_replacing(&destination, &bytes)?;
    fs::remove_file(result).map_err(|source| EvalError::Io {
        path: result.to_path_buf(),
        source,
    })
}

/// Read the eval's task from its initial input.
pub(crate) fn task(document: &EvalDocument) -> Result<String, EvalError> {
    document
        .input
        .get("task")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            EvalError::Invalid(format!(
                "eval {:?} requires a string task in its input",
                document.slug
            ))
        })
}

/// Build the judge input for one sample.
///
/// The criteria are the traits the judge decides: each declared criterion is one acceptance trait,
/// sent to the judge as the JSON string its graph contract declares, and a criterion that declares
/// a command carries that command so the judge can run it rather than guess at it. The judge is
/// launched at the delivered revision, so it reads `baseRevision..tipRevision` itself and no patch
/// is copied into the input, where it could only be truncated.
pub(crate) fn judge_input(
    document: &EvalDocument,
    repository: &str,
    base: &str,
    tip: &str,
) -> Result<JudgeInput, EvalError> {
    let criteria = judged_criteria(document);
    let traits = criteria
        .iter()
        .map(|criterion| {
            let mut trait_ = serde_json::json!({
                "id": criterion.id,
                "description": criterion.description.as_deref().unwrap_or_default(),
            });
            // A command-free criterion keeps its original two fields, so an eval that declares no
            // command sends its judge exactly the traits it sent before.
            if let Some(command) = &criterion.command {
                trait_["command"] = Value::from(command.clone());
            }
            trait_
        })
        .collect::<Vec<_>>();
    Ok(JudgeInput {
        task: task(document)?,
        traits: serde_json::to_string(&traits)?,
        repository: repository.to_owned(),
        base_revision: base.to_owned(),
        tip_revision: tip.to_owned(),
    })
}

/// The criteria a judge decides: every declared criterion, command criteria included.
///
/// A command criterion is still the judge's to decide, because the judge is the process that runs
/// the command in its own checkout; it reports the exit code and the reduction turns that code into
/// the pass or the fail.
pub(crate) fn judged_criteria(document: &EvalDocument) -> Vec<EvalCriterion> {
    document.scoring.criteria.clone()
}

/// Parse the verdicts a judge run returned, failing on a malformed or unaddressable judge output.
///
/// A verdict must name one of the criteria the eval declared. An unknown id is a judge fault, not
/// a free pass: silently scoring it at the default weight would let a judge invent its own rubric.
/// Repeated ids are collapsed to their first verdict so one criterion can score at most once.
pub(crate) fn verdicts(
    output: &Value,
    criteria: &[EvalCriterion],
) -> Result<Vec<Verdict>, EvalError> {
    let verdicts = output.get("verdicts").cloned().ok_or_else(|| {
        EvalError::Invalid("the judge returned no verdicts in its terminal output".to_owned())
    })?;
    let parsed: Vec<Verdict> = serde_json::from_value(verdicts).map_err(|error| {
        EvalError::Invalid(format!("the judge returned malformed verdicts: {error}"))
    })?;
    let declared = criteria
        .iter()
        .map(|criterion| criterion.id.as_str())
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let mut unique = Vec::with_capacity(parsed.len());
    for verdict in parsed {
        if !declared.contains(verdict.id.as_str()) {
            return Err(EvalError::Invalid(format!(
                "the judge returned a verdict for unknown criterion {:?}",
                verdict.id
            )));
        }
        if seen.insert(verdict.id.clone()) {
            unique.push(verdict);
        }
    }
    Ok(unique)
}

/// Everything one reduction needs besides the recorded evidence itself.
#[derive(Clone, Copy)]
pub(crate) struct SummaryRequest<'a> {
    pub document: &'a EvalDocument,
    pub stamp: &'a str,
    pub target: &'a str,
    pub pricing: Option<&'a PricingSnapshot>,
}

/// Aggregate every recorded sample into the summary the run publishes.
///
/// Cost is priced here, once, from the prices this stamp recorded, so a resumed pass reduces the
/// same evidence to the same numbers without fetching anything.
pub(crate) fn summarize(
    request: SummaryRequest<'_>,
    mut samples: Vec<SampleSummary>,
) -> RunSummary {
    let SummaryRequest {
        document,
        stamp,
        target,
        pricing,
    } = request;
    let models = document
        .arms
        .iter()
        .map(|arm| (arm.id.clone(), arm_models(arm)))
        .collect::<BTreeMap<_, _>>();
    let references = document
        .scoring
        .pricing
        .as_ref()
        .map(|pricing| &pricing.models);
    for sample in &mut samples {
        let pair = models.get(&sample.arm).and_then(sole_pair);
        // The eval's own map is the override, keyed by identifier, and the catalog's pair match is
        // the fallback: one identifier may be priced differently per provider the arms ran.
        let declared = references.and_then(|references| {
            let (_, model) = pair?;
            references.get(model)
        });
        let reference = declared.map(String::as_str).or_else(|| {
            pricing.and_then(|pricing| {
                let (provider, model) = pair?;
                pricing.reference(&format!("{provider}/{model}"))
            })
        });
        sample.cost_usd = match (pricing, reference, sample.usage.as_ref()) {
            (Some(pricing), Some(reference), Some(usage)) => pricing.cost(reference, usage),
            _ => None,
        };
    }
    let totals = document
        .arms
        .iter()
        .map(|arm| arm_totals(arm, &samples))
        .collect::<Vec<_>>();
    let baseline = document
        .scoring
        .baseline
        .as_ref()
        .and_then(|baseline| totals.iter().find(|total| &total.id == baseline));
    let weights = document.scoring.efficiency.unwrap_or_default().weights();
    let arms = totals
        .iter()
        .map(|total| {
            let measured = figure(&total.measured);
            let measured_median = median_figure(&total.measured);
            let priced = figure(&total.priced);
            let priced_median = median_figure(&total.priced);
            let reference = baseline
                .map(|baseline| (figure(&baseline.priced), median_figure(&baseline.priced)));
            let arm_models = models.get(&total.id);
            ArmSummary {
                id: total.id.clone(),
                samples: total.samples,
                succeeded: total.succeeded,
                failed: total.failed,
                verdicts: total.verdicts,
                passed: total.passed,
                unmeasured: total.unmeasured,
                score: mean(&total.quality),
                score_median: median(&total.quality),
                measured: count(total.measured.durations.len()),
                duration_ms_mean: measured.time,
                duration_ms_median: measured_median.time,
                model: arm_models
                    .and_then(|models| sole_pair(models))
                    .map(|(_, model)| model.clone()),
                provider: arm_models
                    .filter(|models| models.len() == 1)
                    .and_then(|models| models.iter().next().map(|(provider, _)| provider.clone())),
                models: arm_models.map_or(0, |models| count(models.len())),
                priced: count(total.priced.cost.len()),
                cost_usd_mean: priced.cost,
                cost_usd_median: priced_median.cost,
                efficiency_mean: reference
                    .and_then(|(baseline, _)| efficiency(priced, baseline, weights)),
                efficiency_median: reference
                    .and_then(|(_, baseline)| efficiency(priced_median, baseline, weights)),
                tokens: count(total.tokens.len()),
                tokens_mean: mean(&total.tokens),
                tokens_median: median(&total.tokens),
            }
        })
        .collect();
    RunSummary {
        slug: document.slug.clone(),
        stamp: stamp.to_owned(),
        target: target.to_owned(),
        judge: document.judge.as_ref().map(|judge| judge.template.clone()),
        baseline: document.scoring.baseline.clone(),
        pricing: pricing.cloned(),
        efficiency: EvalEfficiency {
            time: weights.0,
            cost: weights.1,
        },
        command_criteria: count(
            document
                .scoring
                .criteria
                .iter()
                .filter(|criterion| criterion.command.is_some())
                .count(),
        ),
        models: document
            .scoring
            .pricing
            .as_ref()
            .map(|pricing| pricing.models.clone())
            .unwrap_or_default(),
        arms,
        samples,
        interrupted: false,
    }
}

/// The population one arm's mean and median figures describe, kept as the values themselves so a
/// mean and a median of the same population cannot be computed over different samples.
struct ArmPopulation {
    quality: Vec<f64>,
    durations: Vec<f64>,
    cost: Vec<f64>,
}

impl ArmPopulation {
    fn new<'a>(samples: impl Iterator<Item = &'a SampleSummary>) -> Self {
        let mut population = Self {
            quality: Vec::new(),
            durations: Vec::new(),
            cost: Vec::new(),
        };
        for sample in samples {
            if let Some(quality) = sample.score {
                population.quality.push(quality);
            }
            if let Some(duration) = sample.duration_ms {
                population.durations.push(duration as f64);
            }
            if let Some(cost) = sample.cost_usd {
                population.cost.push(cost);
            }
        }
        population
    }
}

/// One arm's recorded samples, counted and grouped into the populations the report describes.
struct ArmTotals {
    id: String,
    samples: u32,
    succeeded: u32,
    failed: u32,
    verdicts: u32,
    passed: u32,
    unmeasured: u32,
    quality: Vec<f64>,
    measured: ArmPopulation,
    priced: ArmPopulation,
    tokens: Vec<f64>,
}

fn arm_totals(arm: &EvalArm, samples: &[SampleSummary]) -> ArmTotals {
    let recorded = samples
        .iter()
        .filter(|sample| sample.arm == arm.id)
        .collect::<Vec<_>>();
    let succeeded = recorded
        .iter()
        .filter(|sample| sample.status == SampleStatus::Succeeded)
        .count();
    let verdicts = recorded
        .iter()
        .flat_map(|sample| sample.verdicts.iter())
        .collect::<Vec<_>>();
    let passed = verdicts.iter().filter(|verdict| verdict.pass).count();
    // Unmeasured criteria are counted per sample and summed, so the arm states how much of its
    // rubric the platform could not measure instead of hiding it in the mean.
    let unmeasured = recorded
        .iter()
        .map(|sample| sample.unmeasured.len())
        .sum::<usize>();
    // Quality describes every sample that recorded a verdict. Time describes the smaller population
    // that also recorded it, and cost the smaller population that also recorded a price. The three
    // are never mixed.
    let measured = ArmPopulation::new(
        recorded
            .iter()
            .copied()
            .filter(|sample| sample.score.is_some() && sample.duration_ms.is_some()),
    );
    let priced = ArmPopulation::new(recorded.iter().copied().filter(|sample| {
        sample.score.is_some() && sample.duration_ms.is_some() && sample.cost_usd.is_some()
    }));
    // Usage is measured, not priced, so a token total does not depend on whether the arm's model has
    // a price. An incomplete total is left out rather than published as an undercount.
    let tokens = recorded
        .iter()
        .filter(|sample| sample.score.is_some() && sample.duration_ms.is_some())
        .filter_map(|sample| sample.usage.as_ref())
        .filter(|usage| usage.complete)
        .map(token_total)
        .collect();
    ArmTotals {
        id: arm.id.clone(),
        samples: count(recorded.len()),
        succeeded: count(succeeded),
        failed: count(recorded.len().saturating_sub(succeeded)),
        verdicts: count(verdicts.len()),
        passed: count(passed),
        unmeasured: count(unmeasured),
        quality: recorded.iter().filter_map(|sample| sample.score).collect(),
        measured,
        priced,
        tokens,
    }
}

/// One population's quality, time and cost, each absent when it recorded none.
#[derive(Clone, Copy, Default)]
struct Figure {
    quality: Option<f64>,
    time: Option<f64>,
    cost: Option<f64>,
}

/// The figures one population reports, so its mean and its median never describe different samples.
fn figure(population: &ArmPopulation) -> Figure {
    Figure {
        quality: mean(&population.quality),
        time: mean(&population.durations),
        cost: mean(&population.cost),
    }
}

/// The same figures over the median of each measured value.
fn median_figure(population: &ArmPopulation) -> Figure {
    Figure {
        quality: median(&population.quality),
        time: median(&population.durations),
        cost: median(&population.cost),
    }
}

/// Normalized efficiency: quality gained per unit of time and cost, relative to the baseline.
///
/// A baseline sample of its own arm scores exactly `1`. Any missing or nonpositive reference term
/// leaves the ratio unknown rather than dividing by it, and so does a missing term of the arm being
/// compared, because a ratio of two different populations would report a gain nothing measured.
fn efficiency(current: Figure, baseline: Figure, weights: (f64, f64)) -> Option<f64> {
    let quality = current.quality?;
    let time = current.time?;
    let cost = current.cost?;
    let reference_quality = baseline.quality?;
    let reference_time = baseline.time?;
    let reference_cost = baseline.cost?;
    if reference_quality <= 0.0 || reference_time <= 0.0 || reference_cost <= 0.0 {
        return None;
    }
    let value = (quality / reference_quality)
        / ((time / reference_time).powf(weights.0) * (cost / reference_cost).powf(weights.1));
    value.is_finite().then_some(value)
}

/// Every provider and model pair an arm's model-bearing nodes ran.
///
/// A run reports usage for the whole run, so a sample can be priced only when one rate describes
/// everything it ran. The provider is part of that rate: a model identifier is opaque, so the same
/// identifier under two providers is two prices. An arm that mixes pairs is left unpriced instead
/// of being priced at one of them, and the report names that reason.
fn arm_models(arm: &EvalArm) -> BTreeSet<(String, String)> {
    let mut models = BTreeSet::new();
    for binding in arm.runtime.nodes.values() {
        match binding {
            NodeRuntimeBinding::Agent { lane, model, .. } => {
                let provider = lane
                    .as_ref()
                    .map_or(arm.runtime.provider.as_str(), |lane| lane.provider_name());
                models.insert((provider.to_owned(), model.as_str().to_owned()));
            }
            NodeRuntimeBinding::Decision { model, .. } => {
                models.insert((
                    arm.runtime.provider.as_str().to_owned(),
                    model.as_str().to_owned(),
                ));
            }
            NodeRuntimeBinding::Script { .. }
            | NodeRuntimeBinding::Request {}
            | NodeRuntimeBinding::CommentDelivery { .. }
            | NodeRuntimeBinding::GitDelivery { .. } => {}
        }
    }
    models
}

/// The one model identifier an arm ran, or `None` when it ran none or several.
/// The one `(provider, model)` pair an arm ran, when it ran exactly one.
fn sole_pair(models: &BTreeSet<(String, String)>) -> Option<&(String, String)> {
    if models.len() != 1 {
        return None;
    }
    models.iter().next()
}

/// Every counter one sample's usage reported, so its cost figure has its evidence beside it.
fn token_total(usage: &TokenUsage) -> f64 {
    let counter = |tokens: Option<TokenCount>| tokens.map_or(0, TokenCount::get);
    let total = u128::from(usage.input_tokens.get())
        + u128::from(usage.output_tokens.get())
        + u128::from(counter(usage.cache_read_input_tokens))
        + u128::from(counter(usage.cache_creation_input_tokens));
    total as f64
}

fn count(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

/// Mean of the recorded values; `None` when nothing was recorded.
fn mean(values: &[f64]) -> Option<f64> {
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

/// Median of the recorded values, averaging the two middle values of an even count.
fn median(values: &[f64]) -> Option<f64> {
    let mut sorted = values.to_vec();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    Some(if sorted.len() % 2 == 0 {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    } else {
        sorted[middle]
    })
}

/// Weighted pass rate over the criteria one sample could measure, using the eval's criteria.
///
/// Every measurable criterion is in the denominator: a judge that omits one, or names one twice,
/// cannot raise the score. Only the first verdict for an id contributes, and a missing verdict
/// counts as not passed. A criterion that recorded no measurement is passed in `unmeasured` and
/// leaves both the numerator and the denominator, because a command that never reported an exit
/// code neither passed nor failed and must not dilute the rate it never took part in.
pub(crate) fn weighted_score(
    criteria: &[EvalCriterion],
    verdicts: &[&Verdict],
    unmeasured: &[Unmeasured],
) -> Option<f64> {
    if criteria.is_empty() || verdicts.is_empty() {
        return None;
    }
    let mut total = 0.0;
    let mut passed = 0.0;
    for criterion in criteria {
        if unmeasured.iter().any(|entry| entry.id == criterion.id) {
            continue;
        }
        total += criterion.weight;
        if verdicts
            .iter()
            .find(|verdict| verdict.id == criterion.id)
            .is_some_and(|verdict| verdict.pass)
        {
            passed += criterion.weight;
        }
    }
    (total > 0.0).then(|| passed / total)
}

/// Render the human-readable report for one aggregate.
///
/// The raw counts describe every declared sample, so they keep their original meaning. Quality is
/// reported over the samples that recorded a verdict and time over the measured population, with
/// one table each and a note for every figure the recorded evidence cannot support.
pub(crate) fn report(summary: &RunSummary) -> String {
    use std::fmt::Write as _;

    let mut report = String::new();
    let _ = writeln!(report, "# Eval report: {}", summary.slug);
    let _ = writeln!(report);
    let _ = writeln!(report, "- Target: `{}`", summary.target);
    let _ = writeln!(report, "- Run: `{}`", summary.stamp);
    if let Some(judge) = &summary.judge {
        let _ = writeln!(report, "- Judge: `{judge}`");
    }
    if let Some(baseline) = &summary.baseline {
        let _ = writeln!(report, "- Baseline: `{baseline}`");
    }
    if let Some(pricing) = &summary.pricing {
        match &pricing.error {
            Some(error) => {
                let _ = writeln!(
                    report,
                    "- Prices: `{}` could not be read: {error}",
                    pricing.source
                );
            }
            None => {
                let _ = writeln!(
                    report,
                    "- Prices: `{}` fetched at {} (Unix epoch milliseconds)",
                    pricing.source, pricing.fetched_at
                );
            }
        }
    }
    if !summary.models.is_empty() {
        let _ = writeln!(report, "- Mapped models: {}", mapped_models(summary));
    }
    if summary.pricing.is_some() {
        let _ = writeln!(
            report,
            "- Efficiency: quality / (time^{} * cost^{}) against the baseline",
            summary.efficiency.time, summary.efficiency.cost
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Definitions");
    report.push('\n');
    if summary.command_criteria == 0 {
        let _ = writeln!(
            report,
            "- Quality (Q): a sample's weighted pass rate over the eval's criteria, counting only \
             the first verdict for each declared criterion and treating a criterion the judge \
             omitted as not passed."
        );
    } else {
        let _ = writeln!(
            report,
            "- Quality (Q): a sample's weighted pass rate over the eval's criteria, counting only \
             the first verdict for each declared criterion and treating a criterion the judge \
             omitted as not passed. A criterion that declares a command is measured only by the \
             exit code the judge recorded for its run of that command; a command that recorded no \
             exit code is unmeasured, which leaves both the numerator and the denominator, so an \
             unrun command can neither pass nor fail a sample."
        );
    }
    let _ = writeln!(
        report,
        "- Time (T): seconds from claiming a sample's run to observing its terminal record, so the \
         target's queue time is included."
    );
    let _ = writeln!(
        report,
        "- Cost (C): US dollars for a sample's run-wide provider usage at the prices this stamp \
         recorded, with the judge's own run excluded."
    );
    let _ = writeln!(
        report,
        "- Efficiency (Eff): an arm's quality divided by its time and cost ratios to the baseline, \
         each raised to the configured exponent, so the baseline itself scores 1.00."
    );
    let _ = writeln!(
        report,
        "- Tokens: the input, output, cache-read and cache-write tokens a sample's run reported, \
         with the judge's own run excluded."
    );
    report.push('\n');
    let _ = writeln!(report, "## Counts");
    report.push('\n');
    let _ = writeln!(
        report,
        "Every declared sample is counted here, whether or not it was scored, measured or priced."
    );
    report.push('\n');
    let _ = writeln!(
        report,
        "| Arm | Samples | Succeeded | Failed | Passed | Verdicts | Unmeasured | Quality | Quality \
         (median) |"
    );
    let _ = writeln!(
        report,
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
    );
    for arm in &summary.arms {
        let _ = writeln!(
            report,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            arm.id,
            arm.samples,
            arm.succeeded,
            arm.failed,
            arm.passed,
            arm.verdicts,
            arm.unmeasured,
            decimal(arm.score),
            decimal(arm.score_median),
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Measured");
    report.push('\n');
    let _ = writeln!(
        report,
        "| Arm | Scored | Measured | Priced | Tokens (n) | Time (s, mean) | Time (s, median) | \
         Cost (USD, mean) | Cost (USD, median) | Tokens (mean) | Tokens (median) |"
    );
    let _ = writeln!(
        report,
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
    );
    for arm in &summary.arms {
        let _ = writeln!(
            report,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            arm.id,
            scored_samples(summary, &arm.id),
            arm.measured,
            arm.priced,
            arm.tokens,
            seconds(arm.duration_ms_mean),
            seconds(arm.duration_ms_median),
            usd(arm.cost_usd_mean),
            usd(arm.cost_usd_median),
            token_count(arm.tokens_mean),
            token_count(arm.tokens_median),
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Efficiency");
    report.push('\n');
    let _ = writeln!(report, "| Arm | Efficiency (mean) | Efficiency (median) |");
    let _ = writeln!(report, "| --- | --- | --- |");
    for arm in &summary.arms {
        let _ = writeln!(
            report,
            "| {} | {} | {} |",
            arm.id,
            ratio(arm.efficiency_mean),
            ratio(arm.efficiency_median),
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Samples");
    report.push('\n');
    let _ = writeln!(
        report,
        "| Arm | Sample | Status | Passed/Verdicts | Quality | Time (s) | Cost (USD) | \
         Target branch |"
    );
    let _ = writeln!(report, "| --- | --- | --- | --- | --- | --- | --- | --- |");
    for sample in &summary.samples {
        let passed = sample
            .verdicts
            .iter()
            .filter(|verdict| verdict.pass)
            .count();
        let _ = writeln!(
            report,
            "| {} | {} | {} | {}/{} | {} | {} | {} | {} |",
            sample.arm,
            sample.sample,
            match sample.status {
                SampleStatus::Succeeded => "succeeded",
                SampleStatus::Failed => "failed",
            },
            passed,
            sample.verdicts.len(),
            decimal(sample.score),
            seconds(sample.duration_ms.map(|milliseconds| milliseconds as f64)),
            usd(sample.cost_usd),
            // The branch is part of the evidence: it is how a reader finds the delivered work of
            // one sample without confusing it with the work of the sample measured beside it.
            sample
                .target_branch
                .as_ref()
                .map_or("n/a", |branch| branch.as_str()),
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Deliveries");
    report.push('\n');
    let _ = writeln!(
        report,
        "The receipt each sample's delivery recorded and the change its judge read. A sample with \
         no receipt is absent rather than shown as a delivery that never happened."
    );
    report.push('\n');
    let _ = writeln!(
        report,
        "| Arm | Sample | Head revision | Pull request | Base revision | Tip revision | Review | \
         Commit |"
    );
    let _ = writeln!(report, "| --- | --- | --- | --- | --- | --- | --- | --- |");
    for sample in &summary.samples {
        let Some(delivery) = &sample.delivery else {
            continue;
        };
        let _ = writeln!(
            report,
            "| {} | {} | {} | {} | {} | {} | {} | {} |",
            sample.arm,
            sample.sample,
            delivery.head_revision.as_deref().unwrap_or("n/a"),
            delivery
                .pull_request_id
                .as_deref()
                .map_or_else(|| "n/a".to_owned(), |id| format!("#{id}"),),
            delivery.base_revision.as_deref().unwrap_or("n/a"),
            delivery.tip_revision.as_deref().unwrap_or("n/a"),
            delivery.url.as_deref().unwrap_or("n/a"),
            delivery.commit_url.as_deref().unwrap_or("n/a"),
        );
    }
    report.push('\n');
    let _ = writeln!(report, "## Verdicts");
    report.push('\n');
    // A command criterion's evidence is its exit code, so an eval that has one gets that column and
    // the others keep exactly the table they always had.
    let exits = summary.command_criteria > 0;
    if exits {
        let _ = writeln!(
            report,
            "A trait whose command recorded no exit code is `unmeasured` rather than passed or \
             failed, and it leaves the sample's quality rather than counting against it."
        );
        report.push('\n');
        let _ = writeln!(
            report,
            "| Arm | Sample | Trait | Verdict | Exit code | Reason |"
        );
        let _ = writeln!(report, "| --- | --- | --- | --- | --- | --- |");
    } else {
        let _ = writeln!(report, "| Arm | Sample | Trait | Verdict | Reason |");
        let _ = writeln!(report, "| --- | --- | --- | --- | --- |");
    }
    for sample in &summary.samples {
        if sample.verdicts.is_empty() && sample.unmeasured.is_empty() {
            // Verdicts are absent for two different reasons, and only one of them is a failure of
            // the sample: it either failed on its own, or it was never judged because the eval
            // declares no judge or the judge run recorded nothing.
            let (verdict, reason) = match (sample.status, summary.judge.is_some()) {
                (SampleStatus::Failed, _) => (
                    "failed",
                    sample
                        .reason
                        .as_deref()
                        .unwrap_or("the sample run did not succeed"),
                ),
                (SampleStatus::Succeeded, true) => (
                    "unjudged",
                    sample
                        .reason
                        .as_deref()
                        .unwrap_or("the judge recorded no verdicts"),
                ),
                (SampleStatus::Succeeded, false) => {
                    ("unjudged", "no judge configured for this eval")
                }
            };
            let _ = if exits {
                writeln!(
                    report,
                    "| {} | {} | - | {verdict} | n/a | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(reason)
                )
            } else {
                writeln!(
                    report,
                    "| {} | {} | - | {verdict} | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(reason)
                )
            };
            continue;
        }
        for verdict in &sample.verdicts {
            if exits {
                let _ = writeln!(
                    report,
                    "| {} | {} | {} | {} | {} | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(&verdict.id),
                    if verdict.pass { "pass" } else { "fail" },
                    exit_code(verdict),
                    escape_cell(&verdict.reason)
                );
            } else {
                let _ = writeln!(
                    report,
                    "| {} | {} | {} | {} | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(&verdict.id),
                    if verdict.pass { "pass" } else { "fail" },
                    escape_cell(&verdict.reason)
                );
            }
        }
        // A criterion nothing measured has no verdict, and the table still names it: leaving it out
        // would read as an eval that never declared it.
        for unmeasured in &sample.unmeasured {
            if exits {
                let _ = writeln!(
                    report,
                    "| {} | {} | {} | unmeasured | n/a | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(&unmeasured.id),
                    escape_cell(&unmeasured.reason)
                );
            } else {
                let _ = writeln!(
                    report,
                    "| {} | {} | {} | unmeasured | {} |",
                    sample.arm,
                    sample.sample,
                    escape_cell(&unmeasured.id),
                    escape_cell(&unmeasured.reason)
                );
            }
        }
    }
    let notes = notes(summary);
    if !notes.is_empty() {
        let _ = writeln!(report);
        let _ = writeln!(report, "## Notes");
        report.push('\n');
        for note in &notes {
            let _ = writeln!(report, "- {note}");
        }
    }
    report
}

/// How many samples of one arm recorded a verdict.
fn scored_samples(summary: &RunSummary, arm: &str) -> usize {
    summary
        .samples
        .iter()
        .filter(|sample| sample.arm == arm && sample.score.is_some())
        .count()
}

/// The criteria one arm's samples left unmeasured, with how many samples left each one.
fn unmeasured_by_criterion(summary: &RunSummary, arm: &str) -> Vec<(String, usize)> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for sample in summary.samples.iter().filter(|sample| sample.arm == arm) {
        for unmeasured in &sample.unmeasured {
            *counts.entry(unmeasured.id.clone()).or_default() += 1;
        }
    }
    counts.into_iter().collect()
}

/// The eval's model-to-catalog mapping, rendered as `identifier` → `reference` pairs.
fn mapped_models(summary: &RunSummary) -> String {
    summary
        .models
        .iter()
        .map(|(model, reference)| format!("`{model}` → `{reference}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// How many of one arm's samples recorded complete run-wide usage.
fn complete_usage(summary: &RunSummary, arm: &str) -> usize {
    summary
        .samples
        .iter()
        .filter(|sample| {
            sample.arm == arm && sample.usage.as_ref().is_some_and(|usage| usage.complete)
        })
        .count()
}

/// Why one arm's samples have no cost, named as precisely as the recorded evidence allows.
///
/// The cause is derived from the recorded population in one order, so the note never names a
/// later cause while an earlier one is the real reason: usage the run never reported completely
/// cannot be priced whatever the catalog says; an arm with no model-bearing node has nothing to
/// price; an arm that ran several `(provider, model)` pairs has no single rate; and only then does
/// the note name the one model the recorded prices lack, including the candidates the catalog
/// stated for an identifier it prices under several providers.
fn unpriced_note(summary: &RunSummary, arm: &ArmSummary) -> String {
    if complete_usage(summary, &arm.id) == 0 {
        return format!(
            "arm `{}` recorded no complete run-wide usage (`usage.complete: false`), so its cost is \
             unmeasured",
            arm.id
        );
    }
    if arm.models == 0 {
        return format!(
            "arm `{}` has no model-bearing node, so its run-wide usage cannot be priced",
            arm.id
        );
    }
    if arm.models > 1 {
        return format!(
            "arm `{}` ran {} `(provider, model)` pairs, so no single price describes its run-wide \
             usage and its cost is unmeasured",
            arm.id, arm.models
        );
    }
    match arm.model.as_deref() {
        Some(model) => match summary.pricing.as_ref().and_then(|pricing| {
            let provider = arm.provider.as_deref()?;
            pricing.ambiguous.get(&format!("{provider}/{model}"))
        }) {
            Some(references) => {
                let pair = arm.provider.as_deref().map_or_else(
                    || format!("model `{model}`"),
                    |provider| format!("`{provider}/{model}`"),
                );
                format!(
                    "arm `{}` uses {pair}, which the catalog prices under {} providers and not \
                     under its own, so its cost is unmeasured until `scoring.pricing.models` names \
                     a reference for it",
                    arm.id,
                    references.len()
                )
            }
            None => format!(
                "arm `{}` uses model `{model}`, which the recorded prices do not cover, so its \
                 cost is unmeasured",
                arm.id
            ),
        },
        None => format!(
            "arm `{}` names no single model, so no single price describes its run-wide usage",
            arm.id
        ),
    }
}

/// Explain every figure the recorded evidence cannot support, so `n/a` never stands unexplained.
fn notes(summary: &RunSummary) -> Vec<String> {
    let mut notes = Vec::new();
    if let Some(error) = summary
        .pricing
        .as_ref()
        .and_then(|pricing| pricing.error.as_deref())
    {
        notes.push(format!(
            "the price catalog could not be read ({error}), so cost and efficiency are unmeasured \
             for this pass"
        ));
    }
    for arm in &summary.arms {
        if arm.samples == 0 {
            notes.push(format!("arm `{}` recorded no sample", arm.id));
            continue;
        }
        let scored = scored_samples(summary, &arm.id);
        if scored == 0 {
            notes.push(format!(
                "arm `{}` recorded no verdict, so its quality is unmeasured",
                arm.id
            ));
        }
        if arm.unmeasured > 0 {
            // The recorded reasons say why each criterion was not measured: a command whose
            // judge recorded no exit code, or a sample that delivered no range for its judge. The
            // note repeats those reasons instead of asserting one cause for all of them.
            let mut causes: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
            for sample in summary.samples.iter().filter(|sample| sample.arm == arm.id) {
                for unmeasured in &sample.unmeasured {
                    causes
                        .entry(bound_reason(&unmeasured.reason))
                        .or_default()
                        .insert(unmeasured.id.as_str());
                }
            }
            let mut explained = causes
                .iter()
                .map(|(reason, ids)| {
                    let names = ids
                        .iter()
                        .map(|id| format!("`{id}`"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{names}: {reason}")
                })
                .collect::<Vec<_>>();
            if explained.len() > MAX_NOTE_CAUSES {
                let omitted = explained.len() - MAX_NOTE_CAUSES;
                explained.truncate(MAX_NOTE_CAUSES);
                explained.push(format!("and {omitted} more recorded reasons"));
            }
            notes.push(format!(
                "arm `{}` recorded {} unmeasured criteria, each with the reason its own \
                 measurement recorded ({}), so its quality covers only what it measured",
                arm.id,
                arm.unmeasured,
                explained.join("; ")
            ));
        }
        if summary.command_criteria > 0 {
            // A command criterion is measured per sample, so the note says how much of the arm the
            // missing evidence covers and which criteria it left out, rather than letting the arm's
            // mean stand for a rubric it only partly measured.
            let by_criterion = unmeasured_by_criterion(summary, &arm.id);
            let samples = summary
                .samples
                .iter()
                .filter(|sample| sample.arm == arm.id && !sample.unmeasured.is_empty())
                .count();
            if !by_criterion.is_empty() {
                let listed = by_criterion
                    .iter()
                    .map(|(id, count)| {
                        format!(
                            "`{id}` in {count} sample{}",
                            if *count == 1 { "" } else { "s" }
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                notes.push(format!(
                    "arm `{}` left a criterion unmeasured in {} of its {} samples ({}), so its \
                     quality covers only the criteria those samples measured",
                    arm.id, samples, arm.samples, listed
                ));
            }
        }
        if arm.measured == 0 {
            notes.push(format!(
                "arm `{}` has no sample with both quality and time, so its time is unmeasured",
                arm.id
            ));
            continue;
        }
        if (arm.measured as usize) < scored {
            notes.push(format!(
                "arm `{}` averages time over {} of its {scored} scored samples",
                arm.id, arm.measured
            ));
        }
        if arm.measured < 3 {
            notes.push(format!(
                "arm `{}` has {} measured sample{}, so its median equals its mean",
                arm.id,
                arm.measured,
                if arm.measured == 1 { "" } else { "s" }
            ));
        }
        if arm.tokens == 0 {
            notes.push(format!(
                "arm `{}` recorded no complete run-wide usage, so its tokens are unmeasured",
                arm.id
            ));
        } else if (arm.tokens as usize) < arm.measured as usize {
            notes.push(format!(
                "arm `{}` sums tokens over {} of its {} measured samples because the rest recorded \
                 no complete usage",
                arm.id, arm.tokens, arm.measured
            ));
        }
        if arm.tokens > 0 && arm.tokens < 3 && arm.measured >= 3 {
            notes.push(format!(
                "arm `{}` has {} token samples, so its token median equals its mean",
                arm.id, arm.tokens
            ));
        }
    }
    if summary.arms.iter().any(|arm| arm.samples > 0) {
        // The capabilities this design needs and the target lacks are requested here rather than
        // simulated on the operator's machine: the report is the channel back to the platform.
        notes.push(
            "platform capabilities this eval requests: a hosted run that creates and reports its \
             own delivery branch; and more than one verifier attempt per node, which the target \
             refuses with `run validation failed: executable node judge uses unsupported native-v2 \
             attempt count 3`. The judge keeps one attempt and retries as fresh runs, so it does not \
             depend on the last item, but a target that admitted more could retry one verified node \
             in place"
                .to_owned(),
        );
    }
    if summary.pricing.is_none() {
        if summary.arms.iter().any(|arm| arm.samples > 0) {
            notes.push(
                "this stamp recorded no prices, so cost and efficiency are unmeasured".to_owned(),
            );
        }
        return notes;
    }
    for arm in &summary.arms {
        if arm.samples == 0 {
            continue;
        }
        if arm.priced == 0 {
            notes.push(unpriced_note(summary, arm));
            continue;
        }
        if (arm.priced as usize) < arm.measured as usize {
            notes.push(format!(
                "arm `{}` averages cost over {} of its {} measured samples",
                arm.id, arm.priced, arm.measured
            ));
        }
        if arm.priced < 3 {
            notes.push(format!(
                "arm `{}` has {} priced sample{}, so its cost median equals its mean",
                arm.id,
                arm.priced,
                if arm.priced == 1 { "" } else { "s" }
            ));
        }
    }
    match &summary.baseline {
        None => {
            notes.push("this eval declares no baseline arm, so efficiency is unmeasured".to_owned())
        }
        Some(baseline) => {
            let reference = summary
                .arms
                .iter()
                .find(|arm| &arm.id == baseline)
                .is_some_and(|arm| arm.efficiency_mean.is_some());
            if !reference {
                notes.push(format!(
                    "arm `{baseline}` is the baseline, but it recorded no quality, time and cost to \
                     normalize against, so efficiency is unmeasured"
                ));
                return notes;
            }
            for arm in &summary.arms {
                if arm.priced > 0 && arm.efficiency_mean.is_none() && &arm.id != baseline {
                    notes.push(format!(
                        "arm `{}` recorded no quality, time and cost together, so its efficiency is \
                         unmeasured",
                        arm.id
                    ));
                }
            }
        }
    }
    notes
}

/// A reported ratio, or `n/a` when the evidence could not produce one.
fn decimal(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_owned(), |value| format!("{value:.2}"))
}

/// A reported duration in seconds, or `n/a` when the sample recorded none.
fn seconds(milliseconds: Option<f64>) -> String {
    milliseconds.map_or_else(
        || "n/a".to_owned(),
        |milliseconds| format!("{:.1}", milliseconds / 1000.0),
    )
}

/// A reported cost in US dollars, or `n/a` when the sample could not be priced.
///
/// One sample can cost a fraction of a cent, so the figure keeps four decimals instead of rounding
/// a real cost down to zero.
fn usd(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_owned(), |value| format!("{value:.4}"))
}

/// A reported token total, or `n/a` when the priced population recorded none.
fn token_count(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_owned(), |value| format!("{value:.0}"))
}

/// A reported efficiency, or `n/a` when the recorded evidence could not normalize it.
fn ratio(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_owned(), |value| format!("{value:.2}"))
}

/// Keep one table cell on one line.
fn escape_cell(value: &str) -> String {
    value.replace('|', "\\|").replace('\n', " ")
}

/// The exit code a verdict recorded, rendered as evidence rather than as a pass or a fail.
///
/// A criterion that declares no command has no exit code, and neither has a command criterion the
/// judge could not run, so the cell says so instead of implying a zero.
fn exit_code(verdict: &Verdict) -> String {
    verdict
        .exit_code
        .map_or_else(|| "n/a".to_owned(), |code| code.to_string())
}

/// Publish one JSON artifact without replacing an earlier one.
pub(crate) fn write_json(destination: &Path, value: &impl Serialize) -> Result<(), EvalError> {
    super::write_once(destination, &json_bytes(value)?)
}

/// Replace the aggregate artifact atomically, keeping one readable copy at all times.
pub(crate) fn replace_json(destination: &Path, value: &impl Serialize) -> Result<(), EvalError> {
    super::write_replacing(destination, &json_bytes(value)?)
}

fn json_bytes(value: &impl Serialize) -> Result<Vec<u8>, EvalError> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}
