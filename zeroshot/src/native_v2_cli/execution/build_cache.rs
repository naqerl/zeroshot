//! Client-side durable build-cache composition. Toolchain names live only here and in the
//! protocol's client table; a host advertises paths, never variables.

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

use openengine_cluster_protocol::{
    NodeName, RuntimeEnvironment, RuntimePlan, SharedPathAdmission, TargetSharedPathsDiscovery,
    shared_path_variables,
};

use crate::native_v2_cli::{BuildCacheMode, NativeV2CliError, RunCommand};

/// Apply the operator's cache mode and node policy to one already-read environment definition.
/// Each step only removes client names; values authored by the operator always win.
pub(super) fn apply(
    run: &RunCommand,
    shared: Option<&TargetSharedPathsDiscovery>,
    environment: &mut Option<RuntimeEnvironment>,
    runtime: &mut RuntimePlan,
) -> Result<(), NativeV2CliError> {
    let advertised = shared
        .filter(|discovery| discovery.kind == openengine_cluster_protocol::SHARED_PATHS_KIND)
        .and_then(TargetSharedPathsDiscovery::repository);
    let Some(repository) = advertised else {
        runtime.cold_nodes_mut().clear();
        *runtime.shared_path_mut() = shared
            .is_some()
            .then(|| SharedPathAdmission::cold("unavailable"));
        return Ok(());
    };
    if run.build_cache == BuildCacheMode::Cold {
        runtime.cold_nodes_mut().clear();
        *runtime.shared_path_mut() = Some(SharedPathAdmission::cold("cold"));
        return Ok(());
    }
    if let Some(workspace) = local_workspace(run)
        && path_is_within(Path::new(&repository.root), &workspace)
    {
        runtime.cold_nodes_mut().clear();
        *runtime.shared_path_mut() = Some(SharedPathAdmission::cold("inside-workspace"));
        return Ok(());
    }

    let mut variables = shared_path_variables(&repository.root)
        .map_err(|error| NativeV2CliError::Usage(error.to_string()))?;
    let definition = environment.get_or_insert_with(RuntimeEnvironment::default);
    let mut client_set = BTreeSet::new();
    for name in variables.keys() {
        if definition.variables.contains_key(name) {
            // The operator already chose this toolchain's cache; do not rewrite it.
            continue;
        }
        client_set.insert(name.clone());
    }
    for name in &client_set {
        let value = variables
            .remove(name)
            .expect("client-set name came from the same table");
        definition.variables.insert(name.clone(), value);
    }
    let cold_nodes = run
        .cold_nodes
        .iter()
        .cloned()
        .collect::<BTreeSet<NodeName>>();
    validate_cold_nodes(runtime, &cold_nodes)?;
    *runtime.cold_nodes_mut() = cold_nodes;
    *runtime.shared_path_mut() = Some(SharedPathAdmission::shared(
        repository.root.clone(),
        client_set,
    ));
    Ok(())
}

fn validate_cold_nodes(
    runtime: &RuntimePlan,
    cold_nodes: &BTreeSet<NodeName>,
) -> Result<(), NativeV2CliError> {
    if let Some(node) = cold_nodes
        .iter()
        .find(|node| !runtime.nodes().contains_key(*node))
    {
        return Err(NativeV2CliError::Usage(format!(
            "--cold-node names unknown node {node}"
        )));
    }
    Ok(())
}

fn local_workspace(run: &RunCommand) -> Option<PathBuf> {
    // Only local runs can have a workspace placed inside the caller's folder. A named target
    // supplies its own durable root, not this checkout.
    if run.target.is_some() {
        return None;
    }
    let workspace = run.cwd.clone().or_else(|| std::env::current_dir().ok())?;
    Some(normalize(&workspace))
}

fn normalize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        lexical_absolute(path)
    } else {
        std::env::current_dir()
            .map(|current| lexical_absolute(&current.join(path)))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

fn lexical_absolute(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    normalized
}

fn path_is_within(path: &Path, parent: &Path) -> bool {
    normalize(path).starts_with(parent)
}

/// Reconcile a retained submission with the reference host's current durable root. A moved or
/// unavailable root must not leave client-authored variables exported in the successor. The
/// predecessor's admission is passed separately because a `--runtime` replacement may not carry
/// the cache metadata even though its environment still contains the predecessor's variables.
pub(crate) fn reconcile_resume(
    submission: &mut crate::native_v2_contract::RunSubmission,
    advertised_root: Option<&str>,
    previous: Option<&SharedPathAdmission>,
    previous_cold_nodes: Option<&BTreeSet<NodeName>>,
) -> Result<(), NativeV2CliError> {
    let old = previous
        .cloned()
        .or_else(|| submission.runtime.shared_path().cloned());
    let Some(admission) = old else {
        return Ok(());
    };
    let Some(old_root) = admission.root.as_deref() else {
        return Ok(());
    };
    if advertised_root == Some(old_root) {
        // A runtime replacement may have dropped both fields even though the environment
        // still exports the predecessor's variables. Restore the exact prior admission.
        *submission.runtime.shared_path_mut() = Some(admission.clone());
        if let Some(cold_nodes) = previous_cold_nodes {
            *submission.runtime.cold_nodes_mut() = cold_nodes.clone();
        }
        return Ok(());
    }
    if let Some(environment) = &mut submission.environment {
        for name in &admission.variables {
            environment.variables.remove(name);
        }
    }
    if let Some(cold_nodes) = previous_cold_nodes {
        *submission.runtime.cold_nodes_mut() = cold_nodes.clone();
    }
    if let Some(root) = advertised_root {
        let mut variables = shared_path_variables(root)
            .map_err(|error| NativeV2CliError::Usage(error.to_string()))?;
        let definition = submission
            .environment
            .get_or_insert_with(RuntimeEnvironment::default);
        let mut client_set = BTreeSet::new();
        for name in variables.keys() {
            if !definition.variables.contains_key(name) {
                client_set.insert(name.clone());
            }
        }
        for name in &client_set {
            let value = variables
                .remove(name)
                .expect("client-set name came from the same table");
            definition.variables.insert(name.clone(), value);
        }
        *submission.runtime.shared_path_mut() =
            Some(SharedPathAdmission::shared(root.to_owned(), client_set));
    } else {
        submission.runtime.cold_nodes_mut().clear();
        *submission.runtime.shared_path_mut() = Some(SharedPathAdmission::cold("unavailable"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "build_cache/tests.rs"]
mod tests;
