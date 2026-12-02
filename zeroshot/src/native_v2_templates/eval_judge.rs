//! Independent per-trait judging of one delivered eval sample.
//!
//! `eval run` expands this template into the judge graph it names, so the authored contract lives
//! here rather than in the eval document: a sample's task, acceptance traits, and the revision
//! range its delivery published go in, and one verdict per trait comes out. The judge works in the
//! delivered checkout and reads the change itself, so no patch has to be copied or truncated.
use openengine_cluster_protocol::{GraphNode, SucceedNode};

use super::*;

const JUDGE: &str = "judge";
const DONE: &str = "done";
const TASK: &str = "task";
const TRAITS: &str = "traits";
const REPOSITORY: &str = "repository";
const BASE_REVISION: &str = "baseRevision";
const TIP_REVISION: &str = "tipRevision";
const VERDICTS: &str = "verdicts";
const EXIT_CODE: &str = "exitCode";

const JUDGE_INSTRUCTIONS: &str = "You are an independent evaluator of a code change. The input has \
     `task` (what the change was asked to do), `traits` (a JSON array of acceptance traits, each \
     {\"id\", \"description\"} and, when the trait is measured by running something, \"command\"), \
     `repository` (the run's target branch, which names the repository and the base the change is compared against), and the revision range this \
     sample published: `baseRevision`, the revision it started from, and `tipRevision`, the \
     revision it delivered. Your working directory is that checkout at `tipRevision`. Read the \
     sample's own change from the repository: `git log --oneline base..tip` and \
     `git diff base..tip`, replacing the names with the revisions given. If `baseRevision` is not \
     in the checkout, fetch it first (`git fetch origin BASE`) instead of asking for a patch. Do \
     not grade a delivery receipt, a run summary, or another sample's change: the range is this \
     sample's own work. Inspect the surrounding code, call sites, and tests as well, because a \
     diff alone can hide regressions outside its changed files. \
     A trait that carries a `command` is measured by running that command, once, in this checkout \
     at `tipRevision`: run it from the checkout root and report the exit code the process returned \
     as `exitCode`. Build output, dependency downloads and other files the command writes stay in \
     this checkout and are discarded with it. Never grade such a trait by reading code: without a \
     real run you have no evidence for it, and any command you did not run makes the trait \
     unmeasured rather than passed or failed. If a command cannot be run here, for example because \
     a dependency, service or tool is absent, report no `exitCode`, set `pass`: false, and begin \
     the `reason` with `no evidence: ` followed by the obstacle; never invent a code and never \
     report a command you did not run as passing. Abandon a command that produces no output for ten \
     minutes the same way, as unmeasured. Apart from what those runs write, treat the checkout as \
     read-only: do not edit, commit, push, or repair the change, and do not run delivery. Judge \
     every trait that carries no `command` against the change by reading it. Return `verdicts` as \
     an array with exactly one entry per input trait, in input order: `id` is the trait id copied exactly, `pass` is true only \
     when the change or its command clearly satisfies the trait and false otherwise, `exitCode` is \
     the code the trait's command returned and is present only for a trait that declares a command, \
     and `reason` is one or two sentences of at most 200 characters that cite concrete files or \
     lines. Never paste a diff, a log, or command output into `reason`. If `baseRevision` and \
     `tipRevision` are the same revision, or the range holds no change, no change is in evidence \
     for this sample: every trait that needs the change is `pass`: false, and its `reason` begins \
     `no evidence: ` followed by what is missing, never inventing a change. A test, build, install, \
     lint or command you did not see run, or saw fail to run, is `pass`: false with a `reason` \
     beginning `no evidence: ` naming it; never report such a trait as passed. Do not add, rename, \
     or skip traits.";

/// One authored acceptance trait and the judge's verdict for it.
fn verdict_type() -> Result<PayloadType, BuiltinTemplateError> {
    record_type(vec![
        ("id", PayloadType::String, true),
        ("pass", PayloadType::Boolean, true),
        ("reason", PayloadType::String, true),
        // Only a trait that declares a command has a code, so the judge omits the field for every
        // other trait instead of reporting one the sequence never ran.
        (EXIT_CODE, PayloadType::Integer, false),
    ])
}

fn verdicts_type() -> Result<PayloadType, BuiltinTemplateError> {
    Ok(array(verdict_type()?))
}

/// The sample a judge receives: everything a judge needs to decide the traits, and nothing else.
///
/// The judge is launched in the platform's checkout at `tipRevision` of `repository`, so it reads
/// `baseRevision..tipRevision` itself; copying a patch into the input would only truncate it.
fn sample_type() -> Result<PayloadType, BuiltinTemplateError> {
    record_type(vec![
        (TASK, PayloadType::String, true),
        (TRAITS, PayloadType::String, true),
        (REPOSITORY, PayloadType::String, true),
        (BASE_REVISION, PayloadType::String, true),
        (TIP_REVISION, PayloadType::String, true),
    ])
}

/// Sample fields carried through the run plus the verdicts the judge writes.
///
/// `verdicts` is not part of the initial input: an array has a deterministic empty value, so a
/// caller supplies only the sample and the reducer materializes the collection the judge fills.
fn judge_state() -> Result<PayloadType, BuiltinTemplateError> {
    let mut fields = vec![
        (TASK, PayloadType::String, true),
        (TRAITS, PayloadType::String, true),
        (REPOSITORY, PayloadType::String, true),
        (BASE_REVISION, PayloadType::String, true),
        (TIP_REVISION, PayloadType::String, true),
    ];
    fields.push((VERDICTS, verdicts_type()?, true));
    record_type(fields)
}

fn judge_step() -> Result<GraphNode, BuiltinTemplateError> {
    Ok(GraphNode::Step(StepNode {
        name: node_name(JUDGE)?,
        worker: worker_ref(crate::native_v2_eval::EVAL_JUDGE_WORKER_REF)?,
        instructions: Some(instructions(JUDGE_INSTRUCTIONS)?),
        input: sample_type()?,
        output: record_type(vec![(VERDICTS, verdicts_type()?, true)])?,
        input_bindings: vec![
            state_input(TASK, TASK)?,
            state_input(TRAITS, TRAITS)?,
            state_input(REPOSITORY, REPOSITORY)?,
            state_input(BASE_REVISION, BASE_REVISION)?,
            state_input(TIP_REVISION, TIP_REVISION)?,
        ],
        write_bindings: vec![output_write(JUDGE, VERDICTS, VERDICTS)?],
        timeout_ms: None,
        attempts: positive(crate::native_v2_eval::EVAL_JUDGE_ATTEMPTS)?,
    }))
}

fn done() -> Result<GraphNode, BuiltinTemplateError> {
    Ok(GraphNode::Succeed(SucceedNode {
        artifacts: BTreeMap::new(),
        name: node_name(DONE)?,
        output: record_type(vec![(VERDICTS, verdicts_type()?, true)])?,
        bindings: vec![state_input(VERDICTS, VERDICTS)?],
    }))
}

pub(super) fn eval_judge_graph() -> Result<GraphSpec, BuiltinTemplateError> {
    let state = judge_state()?;
    let route = choice(
        "judge_result",
        state.clone(),
        vec![ChoiceBranch {
            when: executable_error_guard(JUDGE)?,
            node: fail("judge_failed", "judge_failed")?,
        }],
        Some(done()?),
    )?;
    graph(
        sample_type()?,
        sequence("run", state, vec![judge_step()?, route], Vec::new())?,
    )
}
