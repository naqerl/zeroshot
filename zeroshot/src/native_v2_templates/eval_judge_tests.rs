//! The judge template's own contract: a trait is decided as prose, and a command named in that
//! prose is run once and judged by what it returned rather than by a separate schema field.

use openengine_cluster_protocol::GraphNode;
use openengine_cluster_testkit::assertions::AssertValue;
use serde_json::json;

use super::*;

const COMMAND_RULE: &str = "If a trait's description names a command to run, run it once in this \
     checkout at `tipRevision` and judge the trait by what it returned; a command you could not \
     run is `pass`: false with a `reason` beginning `no evidence: `, because reading the change is \
     no evidence for it.";

#[test]
fn the_judge_decides_a_trait_named_in_prose_with_a_three_field_verdict() {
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
        .expect("the judge is told how to decide each trait")
        .as_str()
        .to_owned();
    assert!(
        instructions.contains(COMMAND_RULE),
        "the judge is told to run a command named in a trait's description: {instructions}"
    );

    let output = serde_json::to_value(&step.output).assert_value();
    let verdict = &output["fields"]["verdicts"]["type"]["items"];
    assert_eq!(verdict["kind"], json!("record"), "{output}");
    let fields = verdict["fields"]
        .as_object()
        .expect("the verdict is a record with fields");
    assert_eq!(
        fields.len(),
        3,
        "the verdict carries no field beyond the trait's answer: {output}"
    );
    for field in ["id", "pass", "reason"] {
        assert_eq!(
            verdict["fields"][field]["required"],
            json!(true),
            "`{field}` stays exactly as it was for every trait: {output}"
        );
    }
}
