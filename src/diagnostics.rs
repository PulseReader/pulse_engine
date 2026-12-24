use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use pulse_core::{Clock, Millis, Status};

use crate::Update;

const LIMIT: u64 = 1024 * 1024;

pub struct Diagnostics {
    path: PathBuf,
    limit: u64,
}

impl Diagnostics {
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self::limited(path, LIMIT)
    }

    pub fn limited(path: impl Into<PathBuf>, limit: u64) -> Self {
        Self {
            path: path.into(),
            limit,
        }
    }

    pub(crate) fn note(&self, update: &Update) {
        let entry = match update {
            Update::Problem {
                session: Some(session),
                problem,
            } => format!("session {}: problem {:?}", session.0, problem.kind),
            Update::Problem {
                session: None,
                problem,
            } => format!("problem {:?}", problem.kind),
            Update::Status {
                session,
                source,
                status,
            } => {
                let state = match status {
                    Status::Failed(problem) => format!("failed {:?}", problem.kind),
                    Status::Retrying { .. } => "retrying".into(),
                    _ => return,
                };
                format!("session {} source {}: {state}", session.0, source.0)
            }
            _ => return,
        };
        self.write(&entry);
    }

    pub(crate) fn write(&self, entry: &str) {
        if let Some(folder) = self.path.parent() {
            let _ = fs::create_dir_all(folder);
        }
        if fs::metadata(&self.path).is_ok_and(|file| file.len() >= self.limit) {
            let mut old = self.path.clone().into_os_string();
            old.push(".1");
            let _ = fs::rename(&self.path, old);
        }
        let at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as Millis);
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            let _ = writeln!(file, "{} UTC {entry}", Clock::UTC.date_time(at));
        }
    }
}
