//! The judge template's own contract: a trait that carries a command is measured by the exit code
//! the judge reports for running it, and never by the judge's reading of the change.

use openengine_cluster_protocol::GraphNode;
use openengine_cluster_testkit::assertions::AssertValue;
use serde_json::json;

use super::*;

#[test]
fn the_judge_reports_the_exit_code_of_a_trait_that_carries_a_command() {
    let graph = BuiltinGraphTemplate::EvalJudge
        .materialize(TemplateDelivery::None)
        .assert_value();
    let GraphNode::Seq(root) = &graph.root else {
        panic!("the judge graph is a sequence");
    };
    let Some(GraphNode::Step(step)) = root.children.as_slice().first() else {
        panic!("the judge graph starts with the step that decides the traits");
    };
    assert_eq!(step.name.as_str(), "judge");

    let instructions = step
        .instructions
        .as_ref()
        .expect("the judge is told how to measure a command")
        .as_str()
        .to_owned();
    assert!(
        instructions.contains("report the exit code the process returned as `exitCode`"),
        "the judge is told to report the code its command returned: {instructions}"
    );
    assert!(
        instructions.contains("Never grade such a trait by reading code"),
        "a command trait is never decided from a reading of the change: {instructions}"
    );
    assert!(
        instructions.contains("begin the `reason` with `no evidence: `"),
        "a command the judge could not run is unmeasured, not failed: {instructions}"
    );

    // The judge's answer carries a code only for a trait that declares a command, so the trait's
    // verdict keeps its original three fields and the code stays an optional fourth.
    let output = serde_json::to_value(&step.output).assert_value();
    let verdict = &output["fields"]["verdicts"]["type"]["items"];
    assert_eq!(verdict["kind"], json!("record"), "{output}");
    assert_eq!(
        verdict["fields"]["exitCode"]["type"],
        json!({"kind": "integer"}),
        "an exit code is an integer, not a string the reduction would have to parse"
    );
    assert_eq!(
        verdict["fields"]["exitCode"]["required"],
        json!(false),
        "a trait with no command records no code at all"
    );
    for field in ["id", "pass", "reason"] {
        assert_eq!(
            verdict["fields"][field]["required"],
            json!(true),
            "`{field}` stays exactly as it was for every trait: {output}"
        );
    }
}
