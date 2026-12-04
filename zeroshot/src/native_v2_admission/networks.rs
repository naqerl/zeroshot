use super::*;

pub(super) fn validate_graph_bindings(
    graph: &GraphSpec,
    runtime: &RuntimePlan,
    context: NativeV2AdmissionContext<'_>,
) -> Result<Vec<ExecutableDeclaration>, NativeV2AdmissionError> {
    let declarations = executable_declarations(&graph.root);
    validate_executable_bindings(&declarations, runtime, context)?;
    validate_network_bindings(graph, runtime)?;
    validate_cold_nodes(runtime)?;
    Ok(declarations)
}

fn validate_cold_nodes(runtime: &RuntimePlan) -> Result<(), NativeV2AdmissionError> {
    if let Some(node) = runtime
        .cold_nodes()
        .iter()
        .find(|node| !runtime.nodes().contains_key(*node))
    {
        return Err(NativeV2AdmissionError::InvalidRuntime(format!(
            "cold node {node} has no runtime binding"
        )));
    }
    Ok(())
}

fn validate_network_bindings(
    graph: &GraphSpec,
    runtime: &RuntimePlan,
) -> Result<(), NativeV2AdmissionError> {
    for (network, declaration) in &graph.networks {
        for node in declaration.members.union(&declaration.publishers) {
            if !matches!(
                runtime.nodes().get(node),
                Some(NodeRuntimeBinding::Agent { .. })
            ) {
                return Err(NativeV2AdmissionError::InvalidRuntimeBinding {
                    node: node.clone(),
                    detail: format!("network {network} participants require an agent binding"),
                });
            }
        }
    }
    Ok(())
}
