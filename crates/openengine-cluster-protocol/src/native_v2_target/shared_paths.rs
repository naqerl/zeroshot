//! Host-advertised durable directories and the client-owned toolchain table that uses them.
//!
//! The target never learns a toolchain name: it advertises absolute roots and their scope. The
//! client turns one repository-scoped path into its own declared environment variables.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{EnvironmentVariableName, NativeV2RunValueError, NodeName, RuntimePlan};

pub const SHARED_PATHS_KIND: &str = "openengine.shared-paths/v1";
pub const MAX_SHARED_PATHS: usize = 4;
pub const MAX_SHARED_PATH_ROOT_BYTES: usize = 1_024;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SharedPathScope {
    Repository,
}

impl SharedPathScope {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Repository => "repository",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        (value == "repository").then_some(Self::Repository)
    }
}

/// One absolute host-owned directory. `quota_bytes` is the host's optional admission limit.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SharedPath {
    pub scope: SharedPathScope,
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_bytes: Option<u64>,
}

impl SharedPath {
    pub fn new(
        scope: SharedPathScope,
        root: impl Into<String>,
        quota_bytes: Option<u64>,
    ) -> Result<Self, NativeV2RunValueError> {
        let path = Self {
            scope,
            root: root.into(),
            quota_bytes,
        };
        path.validate()?;
        Ok(path)
    }

    pub fn validate(&self) -> Result<(), NativeV2RunValueError> {
        validate_shared_path_root(&self.root)
    }
}

/// Frozen as `{kind, paths}`. Unknown scopes and unknown entries are ignored by the lenient
/// discovery decoder so a newer host never blocks an older client.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "TargetSharedPathsDiscoveryWire")]
pub struct TargetSharedPathsDiscovery {
    pub kind: String,
    pub paths: Vec<SharedPath>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetSharedPathsDiscoveryWire {
    kind: String,
    paths: Vec<SharedPath>,
}

impl TryFrom<TargetSharedPathsDiscoveryWire> for TargetSharedPathsDiscovery {
    type Error = NativeV2RunValueError;

    fn try_from(wire: TargetSharedPathsDiscoveryWire) -> Result<Self, Self::Error> {
        if wire.kind != SHARED_PATHS_KIND {
            return Err(NativeV2RunValueError(
                "unsupported shared path discovery kind",
            ));
        }
        Self::new(wire.paths)
    }
}

impl TargetSharedPathsDiscovery {
    pub fn new(paths: Vec<SharedPath>) -> Result<Self, NativeV2RunValueError> {
        let discovery = Self {
            kind: SHARED_PATHS_KIND.to_owned(),
            paths,
        };
        discovery.validate()?;
        Ok(discovery)
    }

    pub fn validate(&self) -> Result<(), NativeV2RunValueError> {
        if self.kind != SHARED_PATHS_KIND {
            return Err(NativeV2RunValueError(
                "unsupported shared path discovery kind",
            ));
        }
        if self.paths.len() > MAX_SHARED_PATHS {
            return Err(NativeV2RunValueError(
                "shared path discovery must contain at most 4 paths",
            ));
        }
        let mut scopes = BTreeSet::new();
        for path in &self.paths {
            path.validate()?;
            if !scopes.insert(path.scope) {
                return Err(NativeV2RunValueError("duplicate shared path scope"));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn repository(&self) -> Option<&SharedPath> {
        self.paths
            .iter()
            .find(|path| path.scope == SharedPathScope::Repository)
    }
}

/// Lenient discovery decoder: a wrong kind or malformed marker means no durable path, never a
/// failed run. Unknown scope values are skipped.
pub(super) fn deserialize_shared_paths<'de, D>(
    deserializer: D,
) -> Result<Option<TargetSharedPathsDiscovery>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(value) = value else {
        return Ok(None);
    };
    Ok(decode_discovery(&value))
}

fn decode_discovery(value: &serde_json::Value) -> Option<TargetSharedPathsDiscovery> {
    if value.get("kind")?.as_str()? != SHARED_PATHS_KIND {
        return None;
    }
    let paths = value.get("paths")?.as_array()?;
    let mut decoded = Vec::new();
    for path in paths {
        let scope = path.get("scope").and_then(serde_json::Value::as_str)?;
        let Some(scope) = SharedPathScope::parse(scope) else {
            continue;
        };
        let root = path.get("root")?.as_str()?.to_owned();
        let quota_bytes = match path.get("quotaBytes") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(value.as_u64()?),
        };
        let path = SharedPath::new(scope, root, quota_bytes).ok()?;
        decoded.push(path);
    }
    TargetSharedPathsDiscovery::new(decoded).ok()
}

fn validate_shared_path_root(root: &str) -> Result<(), NativeV2RunValueError> {
    if root.is_empty()
        || root.len() > MAX_SHARED_PATH_ROOT_BYTES
        || !root.starts_with('/')
        || root == "/"
        || root
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
        || root.contains("//")
        || root.split('/').any(|segment| segment == "..")
    {
        return Err(NativeV2RunValueError(
            "shared path root must be one absolute, bounded, whitespace-free path without // or .. segments",
        ));
    }
    Ok(())
}

/// Client-side toolchain vocabulary. This table never enters platform/host code.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SharedPathToolchain {
    pub name: &'static str,
    pub variable: &'static str,
    pub subdirectory: &'static str,
}

pub const SHARED_PATH_TOOLCHAINS: &[SharedPathToolchain] = &[
    SharedPathToolchain {
        name: "cargo",
        variable: "CARGO_TARGET_DIR",
        subdirectory: "cargo-target",
    },
    SharedPathToolchain {
        name: "go",
        variable: "GOCACHE",
        subdirectory: "go-build",
    },
    SharedPathToolchain {
        name: "npm",
        variable: "npm_config_cache",
        subdirectory: "npm-cache",
    },
];

/// Toolchain names in the same stable order as the table, for the client report.
#[must_use]
pub fn shared_path_tool_names() -> Vec<&'static str> {
    SHARED_PATH_TOOLCHAINS
        .iter()
        .map(|toolchain| toolchain.name)
        .collect()
}

/// The exact three variables the client sets for one repository-scoped root.
pub fn shared_path_variables(
    root: &str,
) -> Result<BTreeMap<EnvironmentVariableName, String>, NativeV2RunValueError> {
    let base = root.trim_end_matches('/');
    SHARED_PATH_TOOLCHAINS
        .iter()
        .map(|toolchain| {
            Ok((
                EnvironmentVariableName::new(toolchain.variable)?,
                format!("{base}/{}", toolchain.subdirectory),
            ))
        })
        .collect()
}

/// Client-authored admission carried beside a runtime plan. Values still travel only as declared
/// environment variables; this records which of them this client set and why a run is cold.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SharedPathAdmission {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub variables: BTreeSet<EnvironmentVariableName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl SharedPathAdmission {
    #[must_use]
    pub fn shared(root: impl Into<String>, variables: BTreeSet<EnvironmentVariableName>) -> Self {
        Self {
            root: Some(root.into()),
            variables,
            reason: None,
        }
    }

    #[must_use]
    pub fn cold(reason: impl Into<String>) -> Self {
        Self {
            root: None,
            variables: BTreeSet::new(),
            reason: Some(reason.into()),
        }
    }

    #[must_use]
    pub fn tool_names(&self) -> Vec<&'static str> {
        SHARED_PATH_TOOLCHAINS
            .iter()
            .filter(|toolchain| {
                EnvironmentVariableName::new(toolchain.variable)
                    .is_ok_and(|name| self.variables.contains(&name))
            })
            .map(|toolchain| toolchain.name)
            .collect()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SharedPathClientReport {
    pub admission: Option<SharedPathAdmission>,
    pub cold_nodes: Vec<NodeName>,
}

impl SharedPathClientReport {
    #[must_use]
    pub fn from_runtime(runtime: &RuntimePlan) -> Self {
        Self {
            admission: runtime.shared_path().cloned(),
            cold_nodes: runtime.cold_nodes().iter().cloned().collect(),
        }
    }

    /// A report that always fits one safe-log line. Truncation keeps the prefix and marks the
    /// omission; a large graph must never turn this speed signal into a run failure.
    #[must_use]
    pub fn bounded_line(&self, max_bytes: usize) -> String {
        const MARKER: &str = " [truncated]";
        let rendered = self.to_string();
        if rendered.len() <= max_bytes {
            return rendered;
        }
        let budget = max_bytes.saturating_sub(MARKER.len());
        let mut end = budget.min(rendered.len());
        while end > 0 && !rendered.is_char_boundary(end) {
            end -= 1;
        }
        let mut bounded = String::with_capacity(end + MARKER.len());
        bounded.push_str(&rendered[..end]);
        bounded.push_str(MARKER);
        bounded
    }
}

impl fmt::Display for SharedPathClientReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.admission {
            Some(admission) if admission.root.is_some() => {
                let tools = admission.tool_names().join(",");
                let cold_nodes = self
                    .cold_nodes
                    .iter()
                    .map(NodeName::as_str)
                    .collect::<Vec<_>>()
                    .join(",");
                write!(
                    formatter,
                    "Build cache: shared root={} tools={}",
                    admission.root.as_deref().unwrap_or_default(),
                    tools
                )?;
                if !cold_nodes.is_empty() {
                    write!(formatter, " cold-nodes={cold_nodes}")?;
                }
                Ok(())
            }
            Some(admission) => write!(
                formatter,
                "Build cache: off reason={}",
                admission.reason.as_deref().unwrap_or("unavailable")
            ),
            None => formatter.write_str("Build cache: off reason=not-advertised"),
        }
    }
}

/// Host preparation report. Hosts own warmth and quota measurements; this type only formats them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SharedPathHostReport {
    pub scope: SharedPathScope,
    pub warm: bool,
    pub previous_bytes: Option<u64>,
    pub last_used: Option<String>,
    pub reason: Option<String>,
}

impl fmt::Display for SharedPathHostReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.warm {
            write!(
                formatter,
                "Shared path: {} warm previousBytes={} lastUsed={}",
                self.scope.as_str(),
                self.previous_bytes.unwrap_or(0),
                self.last_used.as_deref().unwrap_or("unknown")
            )
        } else {
            write!(
                formatter,
                "Shared path: {} cold reason={}",
                self.scope.as_str(),
                self.reason.as_deref().unwrap_or("unavailable")
            )
        }
    }
}
