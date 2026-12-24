#![allow(dead_code)]

use std::{
    collections::HashMap,
    thread,
    time::{Duration, Instant},
};

use pulse_core::{Filter, Line, Load, ProjectId, Row, SessionId, UNMAPPED};
use pulse_engine::{
    Command, Engine, Parts, Update, everything,
    testing::{TestFiles, TestKeeper, TestServers, parts},
};

pub struct Front {
    pub engine: Engine,
    pub session: SessionId,
    pub rows: Vec<Row>,
    others: HashMap<SessionId, Vec<Row>>,
    pub seen: Vec<Update>,
    pub view: u64,
}

pub fn text(line: &Line) -> &str {
    &line.message
}

impl Front {
    pub fn start(parts: Parts) -> Self {
        Self {
            engine: Engine::start(parts),
            session: SessionId(0),
            rows: Vec::new(),
            others: HashMap::new(),
            seen: Vec::new(),
            view: 0,
        }
    }

    pub fn send(&self, command: Command) {
        self.engine.commands.send_blocking(command).unwrap();
    }

    pub fn screen(&mut self, session: SessionId) -> &mut Vec<Row> {
        if session == self.session {
            &mut self.rows
        } else {
            self.others.entry(session).or_default()
        }
    }

    pub fn focus(&mut self, session: SessionId) {
        if session != self.session {
            let held = self.others.remove(&session).unwrap_or_default();
            let old = std::mem::replace(&mut self.rows, held);
            self.others.insert(self.session, old);
            self.session = session;
        }
    }

    pub fn take(&mut self) -> Option<Update> {
        let update = self.engine.updates.try_recv().ok()?;
        match &update {
            Update::Rows {
                session,
                trimmed,
                from,
                rows,
                ..
            } => {
                let screen = self.screen(*session);
                screen.drain(..*trimmed);
                screen.truncate(*from);
                screen.extend(rows.iter().cloned());
            }
            Update::Earlier {
                session,
                trimmed,
                rows,
                ..
            } => {
                let screen = self.screen(*session);
                screen.truncate(screen.len() - trimmed);
                screen.splice(0..0, rows.iter().cloned());
            }
            _ => {}
        }
        Some(update)
    }

    pub fn wait(&mut self, what: &str, mut found: impl FnMut(&Update, &[Row]) -> bool) -> Update {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            match self.take() {
                Some(update) => {
                    if found(&update, &self.rows) {
                        return update;
                    }
                    self.seen.push(update);
                }
                None => thread::sleep(Duration::from_millis(2)),
            }
        }
        panic!(
            "never saw {what}: {:#?}",
            self.seen.iter().rev().take(5).collect::<Vec<_>>()
        );
    }

    pub fn until_rows(&mut self, what: &str, done: impl Fn(&[Row]) -> bool) {
        if done(&self.rows) {
            return;
        }
        self.wait(what, |_, rows| done(rows));
    }

    pub fn open(&mut self, project: ProjectId, stream: bool) -> SessionId {
        self.send(Command::Open {
            request: 1,
            project,
            sources: None,
            stream,
        });
        let mut session = None;
        self.wait("ready", |update, _| {
            if let Update::Opened { session: id, .. } = update {
                session = Some(*id);
            }
            matches!(update, Update::Ready(id) if Some(*id) == session)
        });
        self.focus(session.unwrap());
        self.session
    }

    pub fn show(&mut self, filter: Filter) {
        self.view += 1;
        let view = self.view;
        self.send(Command::Show {
            session: self.session,
            view,
            filter,
        });
        self.wait(
            "rows",
            |update, _| matches!(update, Update::Rows { view: v, from: 0, .. } if *v == view),
        );
    }

    pub fn messages(&self) -> Vec<&str> {
        self.rows
            .iter()
            .map(|row| match row {
                Row::Line { line, .. } => text(line),
                Row::Marker { text, .. } => text,
            })
            .collect()
    }

    pub fn add(&mut self, paths: &[&str]) {
        self.add_loading(paths, Load::default());
    }

    pub fn add_loading(&mut self, paths: &[&str], load: Load) {
        self.send(Command::AddFiles {
            project: UNMAPPED,
            paths: paths.iter().map(Into::into).collect(),
            load,
        });
        self.wait(
            "the workspace",
            |update, _| matches!(update, Update::Workspace(w) if w.sources.len() >= paths.len()),
        );
    }
}

pub fn stage(files: &TestFiles) -> (Front, TestKeeper) {
    let keeper = TestKeeper::default();
    let front = Front::start(parts(files, &TestServers::default(), &keeper));
    (front, keeper)
}

pub fn filter(text: &str) -> Filter {
    Filter {
        text: text.into(),
        ..everything()
    }
}

pub fn question(front: &mut Front) -> u64 {
    let update = front.wait("a question", |u, _| matches!(u, Update::Question { .. }));
    match update {
        Update::Question { id, .. } => id,
        _ => unreachable!(),
    }
}
