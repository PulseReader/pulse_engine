use std::{
    collections::{BTreeMap, HashMap, HashSet},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, mpsc},
};

use pulse_core::{Counts, Filter, LevelSet, LineId, Problem, ProblemKind, Selection, SessionId};

use crate::{
    Update,
    connect::lock,
    engine::Event,
    store::{Cursor, Store},
    view::{Lines, View},
};

pub(crate) type Shows = Arc<Mutex<HashMap<SessionId, u64>>>;

pub(crate) const COPY_LINES: usize = 200_000;
const COPY_BYTES: usize = 32 << 20;
const COPY_AT_ONCE: usize = 4_096;

pub(crate) struct Snapshot {
    pub store: Store,
    pub markers: BTreeMap<LineId, Arc<str>>,
    pub levels: LevelSet,
    pub fields: HashSet<Arc<str>>,
}

impl Snapshot {
    fn lines(&self) -> Lines<'_> {
        Lines {
            store: &self.store,
            markers: &self.markers,
            levels: &self.levels,
            fields: &self.fields,
        }
    }
}

pub(crate) struct Wanted {
    pub request: u64,
    pub from: Option<LineId>,
    pub before: usize,
    pub after: usize,
}

pub(crate) enum Search {
    Show {
        session: SessionId,
        ticket: u64,
        number: u64,
        filter: Filter,
        data: Snapshot,
    },
    Page {
        session: SessionId,
        filter: Filter,
        wanted: Wanted,
        data: Snapshot,
    },
    Copy {
        session: SessionId,
        positions: Vec<usize>,
        total: usize,
        data: Snapshot,
    },
}

impl Search {
    fn session(&self) -> SessionId {
        match self {
            Self::Show { session, .. }
            | Self::Page { session, .. }
            | Self::Copy { session, .. } => *session,
        }
    }

    pub(crate) fn run(self, shows: &Shows) -> Option<Event> {
        match self {
            Self::Show {
                session,
                ticket,
                number,
                filter,
                data,
            } => {
                let stale = || newer(shows, session, ticket);
                if stale() {
                    return None;
                }
                let lines = data.lines();
                let mut view = View::new(number, filter, &lines);
                view.update_unless(&lines, 0, stale)?;
                Some(Event::Searched {
                    session,
                    ticket,
                    view: Box::new(view),
                })
            }
            Self::Page {
                session,
                filter,
                wanted,
                data,
            } => {
                let closed = || !lock(shows).contains_key(&session);
                page(session, &data.lines(), filter, wanted, closed).map(Event::Tell)
            }
            Self::Copy {
                session,
                positions,
                total,
                data,
            } => Some(Event::Tell(copy(session, &data.lines(), &positions, total))),
        }
    }
}

pub(crate) fn newer(shows: &Shows, session: SessionId, ticket: u64) -> bool {
    lock(shows).get(&session).is_none_or(|sent| *sent > ticket)
}

pub(crate) fn run(jobs: mpsc::Receiver<Search>, shows: Shows, events: mpsc::Sender<Event>) {
    for job in jobs {
        let session = job.session();
        let done = catch_unwind(AssertUnwindSafe(|| job.run(&shows))).unwrap_or_else(|_| {
            Some(Event::Tell(Update::Problem {
                session: Some(session),
                problem: Problem::new(
                    ProblemKind::Internal,
                    "Searching stopped unexpectedly.",
                    "Try the search again.",
                ),
            }))
        });
        if let Some(event) = done
            && events.send(event).is_err()
        {
            return;
        }
    }
}

fn page(
    session: SessionId,
    lines: &Lines,
    filter: Filter,
    wanted: Wanted,
    closed: impl Fn() -> bool,
) -> Option<Update> {
    let filter = Filter {
        only_matches: true,
        ..filter
    };
    let mut view = View::new(0, filter, lines);
    view.update_unless(lines, 0, closed)?;
    let counts = view.counts(lines.levels);
    let total = view.lines();
    let at = match wanted.from {
        Some(from) => view.lines_before(view.row_of(lines.store.before(from))),
        None if wanted.after == 0 => total,
        None => 0,
    };
    let start = at.saturating_sub(wanted.before);
    let end = at.saturating_add(wanted.after).min(total);
    let mut cursor = Cursor::default();
    lines
        .store
        .prepare((start..end).filter_map(|line| view.nth_line(line)));
    Some(Update::Page {
        session,
        request: wanted.request,
        next: view.nth_line(end).map(|at| lines.store.id(at)),
        lines: (start..end)
            .filter_map(|line| view.nth_line(line))
            .map(|at| lines.store.line(at, &mut cursor))
            .collect(),
        total,
        counts,
    })
}

fn copy(session: SessionId, lines: &Lines, positions: &[usize], total: usize) -> Update {
    let mut cursor = Cursor::default();
    let (mut text, mut copied) = (String::new(), 0);
    'parts: for part in positions.chunks(COPY_AT_ONCE) {
        lines.store.prepare(part.iter().copied());
        for &at in part {
            let line = lines.store.line(at, &mut cursor);
            let message = line.message.trim_end_matches('\r');
            if copied > 0 {
                if text.len() + message.len() >= COPY_BYTES {
                    break 'parts;
                }
                text.push('\n');
            }
            text.push_str(message);
            copied += 1;
        }
    }
    Update::Copied {
        session,
        text,
        lines: copied,
        total,
    }
}

pub(crate) fn no_page(session: SessionId, request: u64) -> Update {
    Update::Page {
        session,
        request,
        lines: Vec::new(),
        total: 0,
        next: None,
        counts: Counts::default(),
    }
}

pub fn everything() -> Filter {
    Filter {
        text: String::new(),
        match_case: false,
        regex: false,
        only_matches: false,
        only_unfit: false,
        range: Selection::everything(i64::MIN),
        hidden_files: Default::default(),
        hidden_levels: Default::default(),
    }
}
