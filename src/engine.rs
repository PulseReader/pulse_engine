use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use pulse_core::{
    Answer, CUSTOM_PATTERN, Change, Counts, FileInfo, FileSet, Filter, Format, Keeper, Line,
    LineId, Load, Location, PatternFormat, Problem, ProblemKind, Project, ProjectId, Question, Row,
    Sample, Selection, SessionId, Source, SourceId, Status, Workspace, group_files, rotation,
};

use crate::{
    Command, Parts, Update,
    connect::{Connections, lock},
    reader::FromReader,
    session::{Session, Spawner},
    view::{Lines, View},
};

const UPDATES: usize = 64;
const APPLY: Duration = Duration::from_millis(50);
const APPLY_LATE: Duration = Duration::from_secs(1);
const LATE: usize = 2_000;
const OVERVIEW: Duration = Duration::from_millis(250);
const SAVE: Duration = Duration::from_millis(300);

pub(crate) enum Event {
    Command(Command),
    Closed,
    Reader {
        epoch: u64,
        message: FromReader,
    },
    Question {
        server: String,
        question: Question,
        reply: mpsc::Sender<Answer>,
    },
    Tell(Update),
    Done {
        server: Option<String>,
        update: Update,
    },
}

type Shows = Arc<Mutex<HashMap<SessionId, u64>>>;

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

        thread::spawn(move || {
            let connections = Arc::new(Connections::new(
                parts.this_computer,
                parts.servers,
                events.clone(),
            ));
            let in_flight = Arc::new(AtomicUsize::new(0));
            let mut core = Core {
                spawner: Spawner {
                    formats: parts.formats,
                    connections,
                    events,
                    alive: alive.clone(),
                    in_flight,
                    next_epoch: 0,
                },
                keeper: parts.keeper,
                workspace: Workspace::default(),
                saving: true,
                unsaved: None,
                past: None,
                sessions: BTreeMap::new(),
                opened: 0,
                questions: HashMap::new(),
                asked: 0,
                busy: HashMap::new(),
                updates: outgoing,
                shows,
                gone: false,
            };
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
    spawner: Spawner,
    keeper: Box<dyn Keeper>,
    workspace: Workspace,
    saving: bool,
    unsaved: Option<Instant>,
    past: Option<Past>,
    sessions: BTreeMap<SessionId, Session>,
    opened: u64,
    questions: HashMap<u64, (String, mpsc::Sender<Answer>)>,
    asked: u64,
    busy: HashMap<String, usize>,
    updates: async_channel::Sender<Update>,
    shows: Shows,
    gone: bool,
}

impl Core {
    fn run(&mut self, inbox: mpsc::Receiver<Event>) {
        match self.keeper.load() {
            Ok(workspace) => self.workspace = workspace,
            Err(problem) => {
                self.saving = false;
                self.problem(problem);
            }
        }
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
            match queued.pop_front() {
                Some(Event::Closed) => break,
                Some(event) => self.handle(event),
                None => {}
            }
            self.tick();
        }
        self.save();
        self.sessions.clear();
        self.questions.clear();
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Command(command) => {
                let done = catch_unwind(AssertUnwindSafe(|| self.command(command)));
                if done.is_err() {
                    self.problem(Problem::new(
                        ProblemKind::Internal,
                        "Something went wrong while doing that.",
                        "Try again.",
                    ));
                }
            }
            Event::Reader { epoch, message } => self.reader_message(epoch, message),
            Event::Question {
                server,
                question,
                reply,
            } => {
                if self.wanted(&server) {
                    self.asked += 1;
                    self.questions.insert(self.asked, (server, reply));
                    self.send(Update::Question {
                        id: self.asked,
                        question,
                    });
                }
            }
            Event::Tell(update) => self.send(update),
            Event::Done { server, update } => {
                if let Some(server) = server
                    && let Some(count) = self.busy.get_mut(&server)
                {
                    *count -= 1;
                    if *count == 0 {
                        self.busy.remove(&server);
                    }
                }
                self.send(update);
            }
            Event::Closed => {}
        }
    }

    fn wanted(&self, server: &str) -> bool {
        self.busy.contains_key(server)
            || self.sessions.values().any(|session| {
                session.sources.iter().any(|running| {
                !running.dead
                    && matches!(&running.source.location, Location::Server(name) if name == server)
            })
            })
    }

    fn withdraw_questions(&mut self) {
        let mut unwanted: Vec<u64> = self
            .questions
            .iter()
            .filter(|(_, (server, _))| !self.wanted(server))
            .map(|(id, _)| *id)
            .collect();
        unwanted.sort();
        for id in unwanted {
            self.questions.remove(&id);
            self.send(Update::Withdrawn(id));
        }
    }

    fn send(&mut self, update: Update) {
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
        if self.unsaved.take().is_some()
            && self.saving
            && let Err(problem) = self.keeper.save(&self.workspace)
        {
            self.problem(problem);
        }
    }

    fn changed(&mut self) {
        self.unsaved = Some(Instant::now() + SAVE);
        self.send_workspace();
    }

    fn send_rows(&mut self, id: SessionId, rows: Option<(usize, Vec<Row>)>) {
        let Some(session) = self.sessions.get(&id) else {
            return;
        };
        let (Some(view), Some((from, rows))) = (&session.view, rows) else {
            return;
        };
        let update = Update::Rows {
            session: id,
            view: view.number,
            from,
            rows,
            counts: view.counts(&session.levels),
        };
        self.send(update);
    }

    fn apply(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if let Some(changed) = session.take_pending() {
            let rows = session.update_view(changed);
            self.send_rows(id, rows);
        }
    }

    fn send_overview(&mut self, id: SessionId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.overview_due = None;
        session.overview_sent = Some(Instant::now());
        let update = Update::Overview {
            session: id,
            overview: Arc::new(session.overview()),
        };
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
    }

    fn reader_message(&mut self, epoch: u64, message: FromReader) {
        if matches!(message, FromReader::Lines(_)) {
            self.spawner.in_flight.fetch_sub(1, Ordering::Relaxed);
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
                    .is_some_and(|view| view.filter.text.contains('='));
                if session.queue(lines) && typed_field {
                    session.take_pending();
                    let rows = session.reset_view();
                    self.send_rows(id, rows);
                }
            }
            FromReader::Retract(line) => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                if let Some(at) = session.store.remove(line) {
                    session.overview_due.get_or_insert_with(Instant::now);
                    let rows = session.update_view(at);
                    self.send_rows(id, rows);
                }
            }
            FromReader::Marker(after, text) => {
                self.apply(id);
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                session.markers.insert(after, text);
                if let Ok(at) = session.store.position(after) {
                    let rows = session.update_view(at);
                    self.send_rows(id, rows);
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
            FromReader::Format { name, misfits } => session.set_format(epoch, name, misfits),
            FromReader::Status(status) => {
                running.dead = matches!(status, Status::Failed(_));
                running.retrying = matches!(status, Status::Retrying { .. });
                let stuck = running.dead || running.retrying;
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
        let first = session.store.lines().first().map(|line| line.id);
        let held = session.store.len();
        let changed = session.take_pending();
        let added = session.store.len() - held;
        let prepended = first.is_some_and(|first| session.store.position(first) == Ok(added));
        if prepended || changed.is_none() {
            let rows = session.prepend_view(added);
            let (view, counts) = session.view.as_ref().map_or_else(Default::default, |view| {
                (view.number, view.counts(&session.levels))
            });
            self.send(Update::Earlier {
                session: id,
                view,
                rows,
                counts,
            });
        } else {
            let rows = changed.and_then(|changed| session.update_view(changed));
            self.send_rows(id, rows);
        }
        self.send_overview(id);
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
            } => self.fetch(session, request, filter, from, before, after),
            Command::LoadEarlier(session) => self.load_earlier(session),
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
                server,
                sets,
                load,
            } => self.add_remote(project, server, sets, load),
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
            Command::Browse { location, folder } => {
                self.work(location.clone(), move |connections| {
                    let place = connections.place(&location)?;
                    let files = place.list(&folder).inspect_err(|problem| {
                        if problem.kind.can_retry() {
                            connections.forget(&location, &place);
                        }
                    })?;
                    Ok(Update::Folder {
                        location,
                        sets: group_files(files),
                    })
                });
            }
            Command::Follow {
                session,
                source,
                on,
            } => self.follow(session, source, on),
            Command::TryNow { session, source } => self.try_now(session, source),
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
        let server = match location {
            Location::Server(name) => Some(name),
            Location::ThisComputer => None,
        };
        if let Some(server) = &server {
            *self.busy.entry(server.clone()).or_default() += 1;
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
            let _ = events.send(Event::Done { server, update });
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
        self.check_ready(id);
    }

    fn close(&mut self, id: SessionId) {
        self.sessions.remove(&id);
        lock(&self.shows).remove(&id);
        self.withdraw_questions();
    }

    fn show(&mut self, id: SessionId, number: u64, filter: Filter) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        session.shown += 1;
        let (shows, shown) = (self.shows.clone(), session.shown);
        let newer = move || lock(&shows).get(&id).is_some_and(|sent| *sent > shown);
        if newer() {
            return;
        }
        if !session.loading_earlier {
            self.apply(id);
        }
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let lines = session.lines();
        let mut view = View::new(number, filter, &lines);
        let Some((from, rows)) = view.update_unless(&lines, 0, newer) else {
            return;
        };
        session.view = Some(view);
        self.send_rows(id, Some((from, rows)));
    }

    fn fetch(
        &mut self,
        id: SessionId,
        request: u64,
        filter: Filter,
        from: Option<LineId>,
        before: usize,
        after: usize,
    ) {
        if self.sessions.get(&id).is_some_and(|s| !s.loading_earlier) {
            self.apply(id);
        }
        let (lines, total, next, counts) = match self.sessions.get(&id) {
            Some(session) => page(&session.lines(), filter, from, before, after),
            None => (Vec::new(), 0, None, Counts::default()),
        };
        self.send(Update::Page {
            session: id,
            request,
            lines,
            total,
            next,
            counts,
        });
    }

    fn change(&mut self, change: Change) {
        let past = change.can_undo().then(|| {
            (
                self.workspace.projects.clone(),
                self.workspace.sources.clone(),
            )
        });
        let keeps_past = matches!(change, Change::RenameProject(..) | Change::SetHistory(_));
        let format_changed = match &change {
            Change::SetFormat(source, _) => Some(*source),
            _ => None,
        };
        if let Err(problem) = self.workspace.apply(change) {
            return self.problem(problem);
        }
        if past.is_some() || !keeps_past {
            self.past = past;
        }
        self.changed();
        self.follow_workspace(format_changed);
    }

    fn undo(&mut self) {
        let Some((projects, sources)) = self.past.take() else {
            return;
        };
        self.workspace.projects = projects;
        self.workspace.sources = sources;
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
                session.restart(source, &self.workspace, &mut self.spawner);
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
            session.restart(source, &self.workspace, &mut self.spawner);
            let rows = session.reset_view();
            self.send_rows(id, rows);
        } else {
            running.control.try_now.store(true, Ordering::Relaxed);
        }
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
            let name = rotation(name).0;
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

    fn add_remote(&mut self, project: ProjectId, server: String, sets: Vec<FileSet>, load: Load) {
        let mut added = Vec::new();
        for set in sets {
            let folder = set
                .files
                .first()
                .and_then(|file| file.path.rsplit_once('/'))
                .map_or("", |(folder, _)| folder);
            let location = Location::Server(server.clone());
            match self
                .workspace
                .add_source(project, location, folder, &set.name, load)
            {
                Ok(id) => added.push(id),
                Err(problem) => self.problem(problem),
            }
        }
        self.added(project, added);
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
    let after = session.pending_first.map_or(0, |first| {
        let lines = session.store.lines();
        lines.len() - lines.partition_point(|line| line.id < first)
    });
    if after > LATE { APPLY_LATE } else { APPLY }
}

fn overview_at(session: &Session) -> Option<Instant> {
    let due = session.overview_due?;
    Some(
        session
            .overview_sent
            .map_or(due, |sent| due.max(sent + OVERVIEW)),
    )
}

type Page = (Vec<Arc<Line>>, usize, Option<LineId>, Counts);

fn page(lines: &Lines, filter: Filter, from: Option<LineId>, before: usize, after: usize) -> Page {
    let filter = Filter {
        only_matches: true,
        ..filter
    };
    let mut view = View::new(0, filter, lines);
    let (_, rows) = view.update(lines, 0);
    let counts = view.counts(lines.levels);
    let found: Vec<_> = rows
        .into_iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } => Some(line),
            Row::Marker { .. } => None,
        })
        .collect();
    let total = found.len();
    let at = match from {
        Some(from) => found.partition_point(|line| line.id < from),
        None if after == 0 => total,
        None => 0,
    };
    let start = at.saturating_sub(before);
    let end = at.saturating_add(after).min(total);
    let next = found.get(end).map(|line| line.id);
    (found[start..end].to_vec(), total, next, counts)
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
