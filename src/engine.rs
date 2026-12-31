use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use pulse_core::{
    Answer, CUSTOM_PATTERN, Change, EVERY_FILE, FileInfo, FileSet, Filter, Format, Keeper, LineId,
    Load, Location, PatternFormat, Problem, ProblemKind, Project, ProjectId, Question, Sample,
    SessionId, Source, SourceId, Status, Workspace, base_name, group_files,
};

use crate::{
    Command, Diagnostics, Goto, Parts, Update,
    connect::{Connections, lock},
    reader::{FromReader, now},
    release,
    search::{self, Search, Shows, Snapshot, Wanted},
    session::{Searching, Session, Spawner, Window},
    view::{Lines, View},
};

const UPDATES: usize = 64;
const APPLY: Duration = Duration::from_millis(50);
const APPLY_LATE: Duration = Duration::from_secs(1);
const LATE: usize = 2_000;
const OVERVIEW: Duration = Duration::from_millis(250);
const OVERVIEW_SHARE: u32 = 10;
const SAVE: Duration = Duration::from_millis(300);
const RELOAD: Duration = Duration::from_secs(1);

pub(crate) enum Event {
    Command(Command),
    Closed,
    Reader {
        epoch: u64,
        message: FromReader,
    },
    Question {
        location: Location,
        question: Question,
        reply: mpsc::Sender<Answer>,
    },
    Tell(Update),
    Done {
        location: Option<Location>,
        update: Update,
    },
    Searched {
        session: SessionId,
        ticket: u64,
        view: Box<View>,
    },
}

pub struct Engine {
    pub commands: async_channel::Sender<Command>,
    pub updates: async_channel::Receiver<Update>,
    done: mpsc::Receiver<()>,
}

impl Engine {
    pub fn start(parts: Parts) -> Self {
        let (commands, incoming) = async_channel::unbounded();
        let (outgoing, updates) = async_channel::bounded(UPDATES);
        let (events, inbox) = mpsc::channel();
        let (alive, done) = mpsc::channel();
        let shows = Shows::default();

        let forward = (
            events.clone(),
            incoming.clone(),
            shows.clone(),
            alive.clone(),
        );
        thread::spawn(move || {
            let (events, incoming, shows, _alive) = forward;
            while let Ok(command) = incoming.recv_blocking() {
                if let Command::Show { session, .. } = &command {
                    *lock(&shows).entry(*session).or_default() += 1;
                }
                if events.send(Event::Command(command)).is_err() {
                    return;
                }
            }
            let _ = events.send(Event::Closed);
        });

        let (searches, jobs) = mpsc::channel();
        let searcher = (shows.clone(), events.clone(), alive.clone());
        thread::spawn(move || {
            let (shows, events, _alive) = searcher;
            search::run(jobs, shows, events);
        });

        thread::spawn(move || {
            let mut core = Core::new(parts, events, alive.clone(), searches, outgoing, shows);
            core.run(inbox);
            incoming.close();
            drop(alive);
        });

        Self {
            commands,
            updates,
            done,
        }
    }

    pub fn stop(self, longest: Duration) -> bool {
        let Self {
            commands,
            updates,
            done,
        } = self;
        commands.close();
        updates.close();
        matches!(
            done.recv_timeout(longest),
            Err(mpsc::RecvTimeoutError::Disconnected)
        )
    }
}

type Past = (Vec<Project>, Vec<Source>);

struct Core {
    window: usize,
    spawner: Spawner,
    keeper: Box<dyn Keeper>,
    workspace: Workspace,
    saving: bool,
    unsaved: Option<Instant>,
    behind: bool,
    checked: Instant,
    reload_failed: bool,
    diagnostics: Option<Diagnostics>,
    searches: mpsc::Sender<Search>,
    past: Option<Past>,
    sessions: BTreeMap<SessionId, Session>,
    opened: u64,
    questions: HashMap<u64, (Location, mpsc::Sender<Answer>)>,
    asked: u64,
    busy: HashMap<Location, usize>,
    updates: async_channel::Sender<Update>,
    shows: Shows,
    gone: bool,
}

impl Core {
    fn new(
        parts: Parts,
        events: mpsc::Sender<Event>,
        alive: mpsc::Sender<()>,
        searches: mpsc::Sender<Search>,
        updates: async_channel::Sender<Update>,
        shows: Shows,
    ) -> Self {
        let connections = Arc::new(Connections::new(
            parts.this_computer,
            parts.servers,
            parts.clouds,
            events.clone(),
        ));
        Self {
            spawner: Spawner {
                formats: parts.formats,
                zone: parts.zone.offset,
                connections,
                events,
                alive,
                in_flight: Arc::new(AtomicUsize::new(0)),
                turns: Arc::default(),
                next_epoch: 0,
            },
            keeper: parts.keeper,
            workspace: Workspace::default(),
            saving: true,
            unsaved: None,
            behind: false,
            checked: Instant::now(),
            reload_failed: false,
            diagnostics: parts.diagnostics,
            window: parts.window.max(2),
            searches,
            past: None,
            sessions: BTreeMap::new(),
            opened: 0,
            questions: HashMap::new(),
            asked: 0,
            busy: HashMap::new(),
            updates,
            shows,
            gone: false,
        }
    }

    fn run(&mut self, inbox: mpsc::Receiver<Event>) {
        self.note("engine started");
        match self.keeper.load() {
            Ok(workspace) => self.workspace = workspace,
            Err(problem) => {
                self.saving = false;
                self.problem(problem);
            }
        }
        self.spawner
            .connections
            .replace(&[], &self.workspace.servers);
        self.spawner
            .connections
            .replace_buckets(&[], &self.workspace.buckets);
        self.workspace.settle();
        self.send_workspace();
        let mut queued = VecDeque::new();
        while !self.gone {
            if queued.is_empty() {
                let wait = self
                    .next_deadline()
                    .map_or(Duration::from_millis(200), |at| {
                        at.saturating_duration_since(Instant::now())
                    });
                match inbox.recv_timeout(wait) {
                    Ok(event) => queued.push_back(event),
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
                queued.extend(inbox.try_iter().take(256));
            }
            let event = queued.pop_front();
            if matches!(event, Some(Event::Closed)) {
                break;
            }
            let done = catch_unwind(AssertUnwindSafe(|| {
                if let Some(event) = event {
                    self.handle(event);
                }
                self.tick();
            }));
            if done.is_err() {
                self.problem(Problem::new(
                    ProblemKind::Internal,
                    "Something went wrong while doing that.",
                    "Try again.",
                ));
            }
        }
        let live: Vec<SourceId> = self.sessions.values().flat_map(Session::live).collect();
        if self.connected(&live) || self.behind {
            self.unsaved = Some(Instant::now());
        }
        self.save();
        lock(&self.shows).clear();
        self.sessions.clear();
        self.questions.clear();
        self.note("engine stopped");
    }

    fn note(&self, entry: &str) {
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.write(entry);
        }
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Command(command) => self.command(command),
            Event::Searched {
                session,
                ticket,
                view,
            } => self.searched(session, ticket, *view),
            Event::Reader { epoch, message } => self.reader_message(epoch, message),
            Event::Question {
                location,
                question,
                reply,
            } => {
                if self.wanted(&location) {
                    self.asked += 1;
                    self.questions.insert(self.asked, (location, reply));
                    self.send(Update::Question {
                        id: self.asked,
                        question,
                    });
                }
            }
            Event::Tell(update) => self.send(update),
            Event::Done { location, update } => {
                if let Some(location) = location
                    && let Some(count) = self.busy.get_mut(&location)
                {
                    *count -= 1;
                    if *count == 0 {
                        self.busy.remove(&location);
                    }
                }
                match &update {
                    Update::Connected(name) => self.keep_server(name),
                    Update::BucketConnected(name) => self.keep_bucket(name),
                    _ => {}
                }
                self.send(update);
            }
            Event::Closed => {}
        }
    }

    fn keep_server(&mut self, name: &str) {
        let Some(server) = self.spawner.connections.added(name) else {
            return;
        };
        let servers = &mut self.workspace.servers;
        let held = servers.iter().position(|held| held.name == name);
        if self.spawner.connections.configured(&server) {
            let Some(at) = held else { return };
            servers.remove(at);
        } else {
            match held {
                Some(at) if servers[at] == server => return,
                Some(at) => servers[at] = server,
                None => servers.push(server),
            }
        }
        self.changed();
    }

    fn keep_bucket(&mut self, name: &str) {
        let Some(bucket) = self.spawner.connections.bucket(name) else {
            return;
        };
        let buckets = &mut self.workspace.buckets;
        match buckets.iter_mut().find(|held| held.name == name) {
            Some(held) if *held == bucket => return,
            Some(held) => *held = bucket,
            None => buckets.push(bucket),
        }
        self.changed();
    }

    fn connected(&mut self, sources: &[SourceId]) -> bool {
        let at = Some(now());
        let mut any = false;
        for source in &mut self.workspace.sources {
            if sources.contains(&source.id) {
                source.connected = at;
                any = true;
            }
        }
        any
    }

    fn read_as(&mut self, id: SourceId, format: String) {
        let held = self.workspace.sources.iter_mut().find(|s| s.id == id);
        if let Some(source) = held
            && source.read_as.as_ref() != Some(&format)
        {
            source.read_as = Some(format);
            self.changed();
        }
    }

    fn reload(&mut self) {
        if !self.saving || self.behind || self.unsaved.is_some() || self.checked.elapsed() < RELOAD
        {
            return;
        }
        self.checked = Instant::now();
        match self.keeper.reload() {
            Ok(changed) => {
                self.reload_failed = false;
                let Some(mut workspace) = changed else { return };
                workspace.settle();
                self.spawner
                    .connections
                    .replace(&self.workspace.servers, &workspace.servers);
                self.spawner
                    .connections
                    .replace_buckets(&self.workspace.buckets, &workspace.buckets);
                let mut edited = workspace.clone();
                edited.keep_activity(&self.workspace);
                if edited != self.workspace {
                    self.past = None;
                }
                self.workspace = workspace;
                self.send_workspace();
                self.follow_workspace(None);
            }
            Err(problem) => {
                if !std::mem::replace(&mut self.reload_failed, true) {
                    self.problem(problem);
                }
            }
        }
    }

    fn wanted(&self, location: &Location) -> bool {
        self.busy.contains_key(location)
            || self.sessions.values().any(|session| {
                session
                    .sources
                    .iter()
                    .any(|running| !running.dead && running.source.location == *location)
            })
    }

    fn withdraw_questions(&mut self) {
        let mut unwanted: Vec<u64> = self
            .questions
            .iter()
            .filter(|(_, (location, _))| !self.wanted(location))
            .map(|(id, _)| *id)
            .collect();
        unwanted.sort();
        for id in unwanted {
            self.questions.remove(&id);
            self.send(Update::Withdrawn(id));
        }
    }

    fn send(&mut self, update: Update) {
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.note(&update);
        }
        if !self.gone && self.updates.send_blocking(update).is_err() {
            self.gone = true;
        }
    }

    fn problem(&mut self, problem: Problem) {
        self.send(Update::Problem {
            session: None,
            problem,
        });
    }

    fn send_workspace(&mut self) {
        self.send(Update::Workspace(Arc::new(self.workspace.clone())));
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.sessions
            .values()
            .flat_map(|session| [apply_at(session), overview_at(session)])
            .chain([self.unsaved])
            .flatten()
            .min()
    }

    fn tick(&mut self) {
        let now = Instant::now();
        if self.unsaved.is_some_and(|at| at <= now) {
            self.save();
        }
        self.reload();
        for id in self.ids() {
            if self.due(id, apply_at, now) {
                self.apply(id);
            }
            if self.due(id, overview_at, now) {
                self.send_overview(id);
            }
        }
    }

    fn ids(&self) -> Vec<SessionId> {
        self.sessions.keys().copied().collect()
    }

    fn due(&self, id: SessionId, at: fn(&Session) -> Option<Instant>, now: Instant) -> bool {
        self.sessions
            .get(&id)
            .and_then(at)
            .is_some_and(|at| at <= now)
    }

    fn save(&mut self) {
        if self.unsaved.take().is_none() || !self.saving {
            return;
        }
        let saved = self.keeper.save(&self.workspace);
        self.behind = saved.is_err();
        if let Err(problem) = saved {
            self.problem(problem);
        }
    }

    fn changed(&mut self) {
        self.unsaved = Some(Instant::now() + SAVE);
        self.send_workspace();
    }

    fn send_rows(&mut self, id: SessionId, changed: Option<usize>) {
        let Some(changed) = changed else {
            return;
        };
        let room = self.window;
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some(view) = &session.view else {
            return;
        };
        let held = session.window;
        let total = view.len();
        let lost = changed < held.start;
        let start = if held.latest {
            let least = total.saturating_sub(room);
            if changed <= held.start {
                least
            } else {
                held.start.max(least)
            }
        } else {
            let start = match held.mark.filter(|_| lost) {
                Some((line, offset)) => view
                    .row_of(session.store.before(line))
                    .saturating_sub(offset),
                None => held.start,
            };
            start.min(total.saturating_sub(1))
        };
        let end = total.min(start.saturating_add(room));
        let shown = held.end - held.start;
        let (trimmed, from) = if lost || start < held.start {
            (shown, start)
        } else {
            let trimmed = (start - held.start).min(shown);
            (trimmed, changed.min(held.end).max(start))
        };
        self.publish(id, start, end, |view, lines| Update::Rows {
            session: id,
            view: view.number,
            trimmed,
            from: from - start,
            rows: view.rows(lines, from..end),
            start,
            length: view.len(),
            before: view.lines_before(start),
            total: view.lines(),
            counts: view.counts(lines.levels),
        });
    }

    fn publish(
        &mut self,
        id: SessionId,
        start: usize,
        end: usize,
        update: impl FnOnce(&View, &Lines) -> Update,
    ) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some(view) = &session.view else {
            return;
        };
        let middle = start + (end - start) / 2;
        session.window = Window {
            start,
            end,
            latest: end == view.len(),
            mark: view
                .line_at(middle)
                .map(|at| (session.store.id(at), middle - start)),
        };
        let update = update(view, &session.lines());
        self.send(update);
    }

    fn scroll(&mut self, id: SessionId, number: u64, to: Goto) {
        let room = self.window;
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some(view) = session.view.as_ref().filter(|view| view.number == number) else {
            return;
        };
        let held = session.window;
        let total = view.len();
        let last_start = total.saturating_sub(room);
        let around = |row: usize| row.saturating_sub(room / 2).min(last_start);
        let start = match to {
            Goto::Row(row) => around(row),
            Goto::Latest => last_start,
            Goto::Line(line) => {
                let row = view.row_of(session.store.before(line));
                if (held.start..held.end).contains(&row) {
                    session.window.mark = Some((line, row - held.start));
                    session.window.latest = false;
                    return;
                }
                around(row)
            }
        };
        let end = total.min(start.saturating_add(room));
        let shown = held.end - held.start;
        self.publish(id, start, end, |view, lines| Update::Rows {
            session: id,
            view: number,
            trimmed: shown,
            from: 0,
            rows: view.rows(lines, start..end),
            start,
            length: view.len(),
            before: view.lines_before(start),
            total: view.lines(),
            counts: view.counts(lines.levels),
        });
    }

    fn find_hit(&mut self, id: SessionId, number: u64, from: Option<LineId>, forward: bool) {
        let Some(session) = self.sessions.get(&id) else {
            return;
        };
        let Some(view) = session.view.as_ref().filter(|view| view.number == number) else {
            return;
        };
        let from = from.and_then(|line| session.store.position(line).ok());
        let Some(row) = view.next_hit(from, forward) else {
            return;
        };
        let Some(line) = view.line_at(row).map(|at| session.store.id(at)) else {
            return;
        };
        self.scroll(id, number, Goto::Line(line));
        self.send(Update::Hit {
            session: id,
            view: number,
            line,
        });
    }

    fn apply(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let changed = session.take_pending();
        let trouble = session.trouble.take();
        if let Some(changed) = changed {
            let changed = session.update_view(changed);
            self.send_rows(id, changed);
        }
        if let Some(problem) = trouble {
            self.send(Update::Problem {
                session: Some(id),
                problem,
            });
        }
    }

    fn send_overview(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.overview_due = None;
        let started = Instant::now();
        let update = Update::Overview {
            session: id,
            overview: Arc::new(session.overview()),
        };
        session.overview_cost = started.elapsed();
        session.overview_sent = Some(Instant::now());
        self.send(update);
    }

    fn check_ready(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if session.ready || session.sources.iter().any(|r| !r.loaded) {
            return;
        }
        session.ready = true;
        self.apply(id);
        self.send_overview(id);
        self.send(Update::Ready(id));
        release::freed_memory();
    }

    fn reader_message(&mut self, epoch: u64, message: FromReader) {
        if let FromReader::Lines(lines) = &message {
            self.spawner
                .in_flight
                .fetch_sub(lines.size(), Ordering::Relaxed);
        }
        let Some((&id, session)) = self
            .sessions
            .iter_mut()
            .find(|(_, session)| session.sources.iter().any(|r| r.epoch == epoch))
        else {
            return;
        };
        let Some(running) = session.running(epoch) else {
            return;
        };
        let source = running.source.id;
        match message {
            FromReader::Lines(lines) => {
                let typed_field = session
                    .view
                    .as_ref()
                    .map(|view| &view.filter)
                    .into_iter()
                    .chain(
                        session
                            .searching
                            .as_ref()
                            .map(|searching| &searching.filter),
                    )
                    .any(|filter| filter.text.contains(['=', '<', '>']));
                if session.queue(lines) && typed_field {
                    session.take_pending();
                    let changed = session.reset_view();
                    self.send_rows(id, changed);
                }
            }
            FromReader::Served { origin, pieces } => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                let changed = session.add_served(source, &origin, &pieces);
                if let Some(at) = changed {
                    let changed = session.update_view(at);
                    self.send_rows(id, changed);
                }
            }
            FromReader::Reset => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                session.forget_lines(source);
                let changed = session.reset_view();
                self.send_rows(id, changed);
            }
            FromReader::Arrived(lines) => {
                session.arrived += lines;
                session.overview_due.get_or_insert_with(Instant::now);
            }
            FromReader::Retract(line) => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                if let Some(at) = session.store.remove(line) {
                    session.touched(at);
                    session.overview_due.get_or_insert_with(Instant::now);
                    let changed = session.update_view(at);
                    self.send_rows(id, changed);
                }
            }
            FromReader::Marker(after, text) => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                session.markers.insert(after, text);
                if let Ok(at) = session.store.position(after) {
                    session.touched(at);
                    let changed = session.update_view(at);
                    self.send_rows(id, changed);
                }
            }
            FromReader::Rotated {
                through,
                shift,
                first,
            } => {
                session.rotated(epoch, through, shift, first);
                session.overview_due.get_or_insert_with(Instant::now);
            }
            FromReader::File { number, name } => {
                session.note_file(epoch, number, name);
                session.overview_due.get_or_insert_with(Instant::now);
            }
            FromReader::Format { name, misfits } => {
                let found = name.clone().filter(|_| running.format != name);
                session.set_format(epoch, name, misfits);
                if let Some(found) = found {
                    self.read_as(source, found);
                }
            }
            FromReader::Status(status) => {
                running.dead = matches!(status, Status::Failed(_));
                running.retrying = matches!(status, Status::Retrying { .. });
                let stuck = running.dead || running.retrying;
                let reached = matches!(status, Status::Following | Status::Stopped) || running.live;
                running.live = matches!(status, Status::Following);
                if reached && self.connected(&[source]) {
                    self.changed();
                }
                self.send(Update::Status {
                    session: id,
                    source,
                    status,
                });
                if stuck
                    && let Some(session) = self.sessions.get_mut(&id)
                    && session.earlier.remove(&epoch)
                {
                    self.finish_earlier(id);
                }
            }
            FromReader::Loaded => {
                running.loaded = true;
                self.check_ready(id);
            }
            FromReader::Earlier { more } => {
                running.has_older = more;
                session.overview_due.get_or_insert_with(Instant::now);
                if session.earlier.remove(&epoch) {
                    self.finish_earlier(id);
                }
            }
            FromReader::Problem(problem) => self.send(Update::Problem {
                session: Some(id),
                problem,
            }),
            FromReader::ConnectFailed(problem) => self.send(Update::ConnectFailed {
                session: id,
                source,
                problem,
            }),
        }
    }

    fn load_earlier(&mut self, id: SessionId) {
        if self.sessions.get(&id).is_none_or(|s| s.loading_earlier) {
            return;
        }
        self.apply(id);
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.loading_earlier = true;
        self.send(Update::LoadingEarlier {
            session: id,
            loading: true,
        });
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        for running in &session.sources {
            if running.has_older && !running.dead && !running.retrying {
                session.earlier.insert(running.epoch);
                running.control.earlier.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.finish_earlier(id);
    }

    fn finish_earlier(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if !session.loading_earlier || !session.earlier.is_empty() {
            return;
        }
        session.loading_earlier = false;
        let first = session.store.first();
        let held = session.store.len();
        let changed = session.take_pending();
        let trouble = session.trouble.take();
        let added = session.store.len() - held;
        let prepended = first.is_some_and(|first| session.store.position(first) == Ok(added));
        if added > 0 {
            session.outdated();
        }
        if prepended || changed.is_none() {
            let rows = session.prepend_view(added);
            self.prepended(id, rows);
        } else {
            let changed = changed.and_then(|changed| session.update_view(changed));
            self.send_rows(id, changed);
        }
        if let Some(problem) = trouble {
            self.send(Update::Problem {
                session: Some(id),
                problem,
            });
        }
        self.send(Update::LoadingEarlier {
            session: id,
            loading: false,
        });
        self.send_overview(id);
        release::freed_memory();
    }

    fn prepended(&mut self, id: SessionId, added: usize) {
        let room = self.window;
        let Some(session) = self.sessions.get(&id) else {
            return;
        };
        let Some(view) = &session.view else {
            return self.send(Update::Earlier {
                session: id,
                view: 0,
                trimmed: 0,
                rows: Vec::new(),
                start: 0,
                length: 0,
                before: 0,
                total: 0,
                counts: Default::default(),
            });
        };
        let held = session.window;
        let number = view.number;
        let shown = held.end - held.start;
        let (start, end, sent) = if held.start == 0 {
            let sent = added.min(room / 2);
            let start = added - sent;
            let end = (held.end + added).min(start.saturating_add(room));
            (start, end, sent)
        } else {
            (held.start + added, held.end + added, 0)
        };
        let trimmed = shown + sent - (end - start);
        self.publish(id, start, end, |view, lines| Update::Earlier {
            session: id,
            view: number,
            trimmed,
            rows: view.rows(lines, start..start + sent),
            start,
            length: view.len(),
            before: view.lines_before(start),
            total: view.lines(),
            counts: view.counts(lines.levels),
        });
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Open {
                request,
                project,
                sources,
                stream,
            } => self.open(request, project, sources, stream),
            Command::Close(session) => self.close(session),
            Command::Show {
                session,
                view,
                filter,
            } => self.show(session, view, filter),
            Command::Fetch {
                session,
                request,
                filter,
                from,
                before,
                after,
            } => {
                let wanted = Wanted {
                    request,
                    from,
                    before,
                    after,
                };
                self.fetch(session, filter, wanted);
            }
            Command::LoadEarlier(session) => self.load_earlier(session),
            Command::Copy {
                session,
                spans,
                left_out,
            } => self.copy(session, &spans, &left_out),
            Command::Scroll { session, view, to } => self.scroll(session, view, to),
            Command::FindHit {
                session,
                view,
                from,
                forward,
            } => self.find_hit(session, view, from, forward),
            Command::Skip { session, file } => {
                if let Some(session) = self.sessions.get(&session) {
                    session.skip(file);
                }
            }
            Command::Change(change) => self.change(change),
            Command::Undo => self.undo(),
            Command::TryLine {
                request,
                project,
                format,
                line,
            } => {
                let sample = self.try_line(project, &format, &line);
                self.send(Update::Sample { request, sample });
            }
            Command::AddFiles {
                project,
                paths,
                load,
            } => self.add_files(project, paths, load),
            Command::AddRemote {
                project,
                location,
                sets,
                load,
            } => self.add_remote(project, location, sets, load),
            Command::AddFolder {
                project,
                location,
                folder,
                load,
            } => self.add_folder(project, location, &folder, load),
            Command::ListServers => {
                let known = self.spawner.connections.known();
                self.send(Update::Servers(known));
            }
            Command::Connect(server) => {
                let name = server.name.clone();
                self.spawner.connections.add(server);
                self.work(Location::Server(name.clone()), move |connections| {
                    connections.place(&Location::Server(name.clone()))?;
                    Ok(Update::Connected(name))
                });
            }
            Command::ConnectBucket(bucket) => {
                let name = bucket.name.clone();
                let location = Location::Cloud(name.clone());
                self.spawner.connections.close(&location);
                self.spawner.connections.add_bucket(bucket);
                self.work(location.clone(), move |connections| {
                    connections.place(&location)?;
                    Ok(Update::BucketConnected(name))
                });
            }
            Command::Browse { location, folder } => {
                self.work(location.clone(), move |connections| {
                    let place = connections.place(&location)?;
                    let listed = place.browse(&folder).inspect_err(|problem| {
                        if problem.kind.can_retry() {
                            connections.forget(&location, &place);
                        }
                    })?;
                    Ok(Update::Folder {
                        location,
                        folder,
                        folders: listed.folders,
                        sets: group_files(listed.files),
                    })
                });
            }
            Command::Follow {
                session,
                source,
                on,
            } => self.follow(session, source, on),
            Command::TryNow { session, source } => self.try_now(session, source),
            Command::Disconnect { session, source } => self.disconnect(session, source),
            Command::Answer { question, answer } => {
                if let Some((_, reply)) = self.questions.remove(&question) {
                    let _ = reply.send(answer);
                }
            }
        }
    }

    fn work(
        &mut self,
        location: Location,
        task: impl FnOnce(&Connections) -> Result<Update, Problem> + Send + 'static,
    ) {
        let location = (location != Location::ThisComputer).then_some(location);
        if let Some(location) = &location {
            *self.busy.entry(location.clone()).or_default() += 1;
        }
        let connections = self.spawner.connections.clone();
        let events = self.spawner.events.clone();
        let alive = self.spawner.alive.clone();
        thread::spawn(move || {
            let _alive = alive;
            let update = catch_unwind(AssertUnwindSafe(|| task(&connections)))
                .unwrap_or_else(|_| {
                    Err(Problem::new(
                        ProblemKind::Internal,
                        "Something went wrong on the server connection.",
                        "Try again.",
                    ))
                })
                .unwrap_or_else(|problem| Update::Problem {
                    session: None,
                    problem,
                });
            let _ = events.send(Event::Done { location, update });
        });
    }

    fn open(
        &mut self,
        request: u64,
        project: ProjectId,
        sources: Option<Vec<SourceId>>,
        stream: bool,
    ) {
        self.opened += 1;
        let id = SessionId(self.opened);
        let mut session = Session::new(project, sources, stream);
        session.sync(&self.workspace, &mut self.spawner);
        lock(&self.shows).entry(id).or_default();
        self.send(Update::Opened {
            request,
            session: id,
        });
        if self.workspace.project(project).is_none() {
            self.send(Update::Problem {
                session: Some(id),
                problem: Problem::new(
                    ProblemKind::NotFound,
                    "That project no longer exists.",
                    "Pick another one.",
                ),
            });
        }
        self.sessions.insert(id, session);
        if let Some(held) = self.workspace.projects.iter_mut().find(|p| p.id == project) {
            held.opened = Some(now());
            self.changed();
        }
        self.check_ready(id);
    }

    fn close(&mut self, id: SessionId) {
        let session = self.sessions.remove(&id);
        let live: Vec<SourceId> = session.iter().flat_map(Session::live).collect();
        if self.connected(&live) {
            self.changed();
        }
        lock(&self.shows).remove(&id);
        self.withdraw_questions();
    }

    fn show(&mut self, id: SessionId, number: u64, filter: Filter) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.shown += 1;
        session.searching = None;
        if search::newer(&self.shows, id, session.shown) {
            return;
        }
        if !session.loading_earlier {
            self.apply(id);
        }
        self.search(id, number, filter);
    }

    fn search(&mut self, id: SessionId, number: u64, filter: Filter) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let job = Search::Show {
            session: id,
            ticket: session.shown,
            number,
            filter: filter.clone(),
            data: Snapshot::from(&*session),
        };
        session.searching = Some(Searching {
            number,
            filter,
            from: usize::MAX,
            again: false,
        });
        let _ = self.searches.send(job);
    }

    fn searched(&mut self, id: SessionId, ticket: u64, mut view: View) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if session.shown != ticket || search::newer(&self.shows, id, ticket) {
            return;
        }
        let Some(searching) = session.searching.take() else {
            return;
        };
        if searching.again {
            return self.search(id, searching.number, searching.filter);
        }
        view.update(&session.lines(), searching.from);
        session.view = Some(view);
        self.send_rows(id, Some(0));
        release::freed_memory();
    }

    fn fetch(&mut self, id: SessionId, filter: Filter, wanted: Wanted) {
        if self.sessions.get(&id).is_some_and(|s| !s.loading_earlier) {
            self.apply(id);
        }
        let Some(session) = self.sessions.get(&id) else {
            return self.send(search::no_page(id, wanted.request));
        };
        let _ = self.searches.send(Search::Page {
            session: id,
            filter,
            wanted,
            data: Snapshot::from(session),
        });
    }

    fn copy(&mut self, id: SessionId, spans: &[(LineId, LineId)], left_out: &[LineId]) {
        if self.sessions.get(&id).is_some_and(|s| !s.loading_earlier) {
            self.apply(id);
        }
        let Some(session) = self.sessions.get(&id) else {
            return;
        };
        let Some(view) = &session.view else {
            return;
        };
        let (positions, total) = view.picked(&session.lines(), spans, left_out, search::COPY_LINES);
        let _ = self.searches.send(Search::Copy {
            session: id,
            positions,
            total,
            data: Snapshot::from(session),
        });
    }

    fn change(&mut self, change: Change) {
        let past = change.can_undo().then(|| {
            (
                self.workspace.projects.clone(),
                self.workspace.sources.clone(),
            )
        });
        let keeps_past = matches!(
            change,
            Change::RenameProject(..)
                | Change::SetHistory(_)
                | Change::ForgetServer(_)
                | Change::ForgetBucket(_)
        );
        let dropped_bucket = match &change {
            Change::ForgetBucket(name) => self
                .workspace
                .buckets
                .iter()
                .find(|bucket| bucket.name == *name)
                .cloned(),
            _ => None,
        };
        let forgotten = match &change {
            Change::ForgetServer(name) => self
                .workspace
                .servers
                .iter()
                .find(|server| server.name == *name)
                .cloned(),
            _ => None,
        };
        let format_changed = match &change {
            Change::SetFormat(source, _) => Some(*source),
            _ => None,
        };
        let creates = matches!(
            change,
            Change::CreateProject(_) | Change::DuplicateProject(_)
        );
        if let Err(problem) = self.workspace.apply(change) {
            return self.problem(problem);
        }
        if creates && let Some(project) = self.workspace.projects.first_mut() {
            project.created = Some(now());
        }
        if past.is_some() || !keeps_past {
            self.past = past;
        }
        if let Some(server) = forgotten {
            self.spawner.connections.replace(&[server], &[]);
        }
        if let Some(bucket) = dropped_bucket {
            if let Err(problem) = self.spawner.connections.forget_bucket(&bucket) {
                self.problem(problem);
            }
            self.past = None;
        }
        self.changed();
        self.follow_workspace(format_changed);
    }

    fn undo(&mut self) {
        let Some((projects, sources)) = self.past.take() else {
            return;
        };
        let newer = self.workspace.clone();
        self.workspace.projects = projects;
        self.workspace.sources = sources;
        self.workspace.keep_activity(&newer);
        self.changed();
        self.follow_workspace(None);
    }

    fn follow_workspace(&mut self, restart: Option<SourceId>) {
        for id in self.ids() {
            self.apply(id);
            let Some(session) = self.sessions.get_mut(&id) else {
                continue;
            };
            let levels = session.levels.clone();
            let dropped = session.sync(&self.workspace, &mut self.spawner);
            let mut reset = dropped || levels != session.levels;
            if let Some(source) = restart
                && session.source(source).is_some_and(|r| r.dead)
            {
                session.restart(source, &self.workspace, false, &mut self.spawner);
                reset = true;
            }
            if reset {
                session.overview_due.get_or_insert_with(Instant::now);
                let rows = session.reset_view();
                self.send_rows(id, rows);
            }
            self.finish_earlier(id);
            self.check_ready(id);
        }
        self.withdraw_questions();
    }

    fn follow(&mut self, id: SessionId, source: SourceId, on: bool) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.follow(source, on);
        let held = self.workspace.sources.iter_mut().find(|s| s.id == source);
        if let Some(held) = held
            && held.follow != on
        {
            held.follow = on;
            self.changed();
        }
    }

    fn try_now(&mut self, id: SessionId, source: SourceId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some(running) = session.source(source) else {
            return;
        };
        if running.dead {
            session.restart(source, &self.workspace, true, &mut self.spawner);
            let rows = session.reset_view();
            self.send_rows(id, rows);
        } else {
            running.control.try_now.store(true, Ordering::Relaxed);
        }
    }

    fn disconnect(&mut self, id: SessionId, source: SourceId) {
        self.apply(id);
        self.spawner.next_epoch += 1;
        let epoch = self.spawner.next_epoch;
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some((location, was_live)) = session.disconnect(source, epoch) else {
            return;
        };
        if was_live && self.connected(&[source]) {
            self.changed();
        }
        self.send(Update::Status {
            session: id,
            source,
            status: Status::Disconnected,
        });
        self.finish_earlier(id);
        self.check_ready(id);
        if location != Location::ThisComputer && !self.wanted(&location) {
            self.spawner.connections.close(&location);
        }
        self.withdraw_questions();
    }

    fn try_line(&self, project: ProjectId, format: &str, line: &str) -> Sample {
        let Some(project) = self.workspace.project(project) else {
            return Sample::DoesNotFit;
        };
        let custom;
        let chosen: &dyn Format = if format.eq_ignore_ascii_case(CUSTOM_PATTERN) {
            match PatternFormat::new(&project.pattern) {
                Ok(pattern) => {
                    custom = pattern;
                    &custom
                }
                Err(error) => return Sample::BrokenPattern(error),
            }
        } else {
            let found = self
                .spawner
                .formats
                .iter()
                .find(|held| held.name().eq_ignore_ascii_case(format));
            match found {
                Some(found) => found.as_ref(),
                None => return Sample::DoesNotFit,
            }
        };
        let file = FileInfo {
            name: String::new(),
            path: String::new(),
            size: 0,
            modified: None,
            identity: None,
            can_read: true,
        };
        let Some(mut parsed) = chosen.parse(line, &file) else {
            return Sample::DoesNotFit;
        };
        for field in &mut parsed.fields {
            let key = pulse_core::FieldKey {
                format: chosen.name().into(),
                field: field.name.clone(),
            };
            if let Some(role) = project.roles.get(&key) {
                field.role = *role;
            }
        }
        Sample::Fits(parsed)
    }

    fn add_files(&mut self, project: ProjectId, paths: Vec<PathBuf>, load: Load) {
        let mut added = Vec::new();
        for path in paths {
            let name = path.file_name().and_then(|name| name.to_str());
            let folder = path.parent().and_then(Path::to_str);
            let (Some(name), Some(folder)) = (name, folder) else {
                self.problem(Problem::new(
                    ProblemKind::Unreadable,
                    format!("{} can’t be added.", path.display()),
                    "Pick a file with a readable name.",
                ));
                continue;
            };
            let name = &base_name(name);
            let location = Location::ThisComputer;
            match self
                .workspace
                .add_source(project, location, folder, name, load)
            {
                Ok(id) => added.push(id),
                Err(problem) => self.problem(problem),
            }
        }
        self.added(project, added);
    }

    fn add_remote(
        &mut self,
        project: ProjectId,
        location: Location,
        sets: Vec<FileSet>,
        load: Load,
    ) {
        let mut added = Vec::new();
        for set in sets {
            let folder = set
                .files
                .first()
                .and_then(|file| file.path.rsplit_once('/'))
                .map_or("", |(folder, _)| folder);
            match self
                .workspace
                .add_source(project, location.clone(), folder, &set.name, load)
            {
                Ok(id) => added.push(id),
                Err(problem) => self.problem(problem),
            }
        }
        self.added(project, added);
    }

    fn add_folder(&mut self, project: ProjectId, location: Location, folder: &str, load: Load) {
        let folder = folder.trim_end_matches('/');
        match self
            .workspace
            .add_source(project, location, folder, EVERY_FILE, load)
        {
            Ok(id) => self.added(project, vec![id]),
            Err(problem) => self.problem(problem),
        }
    }

    fn added(&mut self, project: ProjectId, sources: Vec<SourceId>) {
        if sources.is_empty() {
            return;
        }
        self.past = None;
        for session in self.sessions.values_mut() {
            if session.project == project {
                sources.iter().for_each(|id| session.include(*id));
            }
        }
        self.changed();
        self.follow_workspace(None);
    }
}

fn apply_at(session: &Session) -> Option<Instant> {
    let since = session.pending_since?;
    (!session.loading_earlier).then(|| since + apply_delay(session))
}

fn apply_delay(session: &Session) -> Duration {
    let after = session
        .pending_first
        .map_or(0, |first| session.store.len() - session.store.before(first));
    if after > LATE { APPLY_LATE } else { APPLY }
}

fn overview_at(session: &Session) -> Option<Instant> {
    let due = session.overview_due?;
    Some(session.overview_sent.map_or(due, |sent| {
        due.max(sent + OVERVIEW.max(session.overview_cost * OVERVIEW_SHARE))
    }))
}

#[cfg(test)]
mod tests {
    use pulse_core::{Line, LineId, Row, UNMAPPED};

    use super::*;
    use crate::{
        everything,
        testing::{TestFiles, TestKeeper, TestServers, parts},
    };

    fn line(at: i64) -> Arc<Line> {
        Arc::new(Line {
            id: LineId {
                at,
                source: SourceId(1),
                file: 1,
                offset: 0,
            },
            severity: None,
            message: "".into(),
            fields: Default::default(),
            raw: "".into(),
            fits: true,
        })
    }

    struct Stage {
        core: Core,
        jobs: mpsc::Receiver<Search>,
        updates: async_channel::Receiver<Update>,
        session: SessionId,
    }

    impl Stage {
        fn new() -> Self {
            let parts = parts(
                &TestFiles::default(),
                &TestServers::default(),
                &TestKeeper::default(),
            );
            let (events, _) = mpsc::channel();
            let (alive, _) = mpsc::channel();
            let (searches, jobs) = mpsc::channel();
            let (outgoing, updates) = async_channel::bounded(UPDATES);
            let mut core = Core::new(parts, events, alive, searches, outgoing, Shows::default());
            core.open(1, UNMAPPED, None, false);
            let session = SessionId(1);
            Self {
                core,
                jobs,
                updates,
                session,
            }
        }

        fn arrive(&mut self, at: impl IntoIterator<Item = i64>) {
            let session = self.core.sessions.get_mut(&self.session).unwrap();
            session.queue(at.into_iter().map(line).collect::<Vec<_>>());
            self.core.apply(self.session);
        }

        fn show(&mut self, view: u64) {
            *lock(&self.core.shows).entry(self.session).or_default() += 1;
            self.core.show(self.session, view, everything());
        }

        fn finish_search(&mut self) {
            let job = self.jobs.try_recv().unwrap();
            let event = job.run(&self.core.shows).unwrap();
            self.core.handle(event);
        }

        fn shown(&self) -> Vec<(u64, Vec<i64>)> {
            std::iter::from_fn(|| self.updates.try_recv().ok())
                .filter_map(|update| match update {
                    Update::Rows { view, rows, .. } => Some((
                        view,
                        rows.iter()
                            .filter_map(|row| match row {
                                Row::Line { line, .. } => Some(line.id.at),
                                Row::Marker { .. } => None,
                            })
                            .collect(),
                    )),
                    _ => None,
                })
                .collect()
        }
    }

    #[test]
    fn lines_that_arrive_during_a_search_are_part_of_its_result() {
        let mut stage = Stage::new();
        stage.arrive([10, 20, 30]);
        stage.show(1);
        stage.arrive([5, 25, 40]);
        assert!(stage.shown().is_empty());
        stage.finish_search();
        assert_eq!(stage.shown(), [(1, vec![5, 10, 20, 25, 30, 40])]);
    }

    #[test]
    fn a_search_over_lines_that_were_dropped_is_done_again() {
        let mut stage = Stage::new();
        stage.arrive([10, 20]);
        stage.show(1);
        let session = stage.core.sessions.get_mut(&stage.session).unwrap();
        session.store.retain(|line| line.at != 10);
        session.reset_view();
        stage.finish_search();
        assert!(stage.shown().is_empty());
        stage.finish_search();
        assert_eq!(stage.shown(), [(1, vec![20])]);
    }

    #[test]
    fn a_result_nobody_waits_for_is_not_sent() {
        let mut stage = Stage::new();
        stage.arrive([10]);
        stage.show(1);
        let first = stage.jobs.try_recv().unwrap();
        let finished = first.run(&stage.core.shows).unwrap();
        stage.show(2);
        stage.core.handle(finished);
        assert!(stage.shown().is_empty());
        stage.finish_search();
        assert_eq!(stage.shown(), [(2, vec![10])]);
    }

    #[test]
    fn lines_that_move_many_rows_are_applied_less_often() {
        let mut session = Session::new(ProjectId(1), None, true);
        session.queue((10..3_000).map(line).collect::<Vec<_>>());
        session.take_pending();
        session.queue(vec![line(5_000)]);
        assert_eq!(apply_delay(&session), APPLY);
        session.queue(vec![line(1)]);
        assert_eq!(apply_delay(&session), APPLY_LATE);
    }
}
