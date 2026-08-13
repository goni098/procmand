use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessSpec {
    pub name: String,
    /// Free-form key/value metadata. Filterable via
    /// [`crate::ProcessFilter::labels`] and shown by `procmand ls` and
    /// `procmand get`. Keys must be non-empty.
    pub labels: BTreeMap<String, String>,
    pub program: PathBuf,
    /// When set, the child is launched as `interpreter program args...`
    /// instead of `program args...` — e.g. `/usr/bin/python3` or `node` with
    /// `program` pointing at a script that need not be executable itself.
    /// There is no auto-detection from the program's file extension.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interpreter: Option<PathBuf>,
    pub args: Vec<OsString>,
    pub cwd: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub stop_timeout: Duration,
    /// When the spec was created, i.e. when the process was spawned. Mirrored
    /// onto [`crate::ProcessInfo`], so readers get it without asking for the
    /// spec.
    pub spawn_at: DateTime<Utc>,
}

impl ProcessSpec {
    pub fn new(name: impl Into<String>, program: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            labels: BTreeMap::new(),
            program: program.into(),
            interpreter: None,
            args: Vec::new(),
            cwd: None,
            env: HashMap::new(),
            stop_timeout: Duration::from_secs(10),
            spawn_at: Utc::now(),
        }
    }

    pub fn label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }

    pub fn labels(
        mut self,
        labels: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.labels
            .extend(labels.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    pub fn interpreter(mut self, interpreter: impl Into<PathBuf>) -> Self {
        self.interpreter = Some(interpreter.into());
        self
    }

    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn args(mut self, args: impl IntoIterator<Item = impl Into<OsString>>) -> Self {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(key.into(), value.into());
        self
    }

    pub fn envs(
        mut self,
        envs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.env
            .extend(envs.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    pub fn stop_timeout(mut self, timeout: Duration) -> Self {
        self.stop_timeout = timeout;
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(Error::EmptyName);
        }
        if self.program.as_os_str().is_empty() {
            return Err(Error::EmptyProgram);
        }
        if self
            .interpreter
            .as_ref()
            .is_some_and(|interpreter| interpreter.as_os_str().is_empty())
        {
            return Err(Error::EmptyInterpreter);
        }
        if self.labels.keys().any(|key| key.trim().is_empty()) {
            return Err(Error::EmptyLabelKey);
        }
        Ok(())
    }
}
