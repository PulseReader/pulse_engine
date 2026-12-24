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
}

impl Search {
    fn session(&self) -> SessionId {
        match self {
            Self::Show { session, .. } | Self::Page { session, .. } => *session,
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
    let found: Vec<_> = view.line_positions().collect();
    let total = found.len();
    let at = match wanted.from {
        Some(from) => found.partition_point(|at| lines.store.id(*at) < from),
        None if wanted.after == 0 => total,
        None => 0,
    };
    let start = at.saturating_sub(wanted.before);
    let end = at.saturating_add(wanted.after).min(total);
    let mut cursor = Cursor::default();
    Some(Update::Page {
        session,
        request: wanted.request,
        next: found.get(end).map(|at| lines.store.id(*at)),
        lines: found[start..end]
            .iter()
            .map(|at| lines.store.line(*at, &mut cursor))
            .collect(),
        total,
        counts,
    })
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
        range: Selection::everything(i64::MIN),
        hidden_files: Default::default(),
        hidden_levels: Default::default(),
    }
}
