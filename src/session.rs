use std::{
    collections::{BTreeMap, HashMap, HashSet},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use pulse_core::{
    Bin, CUSTOM_PATTERN, ERROR_SEVERITY, FieldRole, FileId, FileOverview, Filter, Format, LevelSet,
    LineId, Location, Millis, Overview, Piece, Problem, ProblemKind, ProjectId, Source, SourceId,
    SourceOverview, Status, Workspace, age, dated, rotation,
};

use crate::{
    blocks::{Block, Origin},
    connect::{Connections, lock},
    engine::Event,
    reader::{Control, FromReader, Job},
    search::Snapshot,
    store::{Packed, Store},
    turns::Turns,
    view::{Lines, View},
};

const BINS: i64 = 120;

struct Tally {
    lines: usize,
    start: i64,
    end: i64,
    bins: Vec<Bin>,
}

pub(crate) struct Spawner {
    pub formats: Vec<Arc<dyn Format>>,
    pub zone: Millis,
    pub connections: Arc<Connections>,
    pub events: mpsc::Sender<Event>,
    pub alive: mpsc::Sender<()>,
    pub in_flight: Arc<AtomicUsize>,
    pub turns: Arc<Turns>,
    pub next_epoch: u64,
}

pub(crate) struct Running {
    pub epoch: u64,
    pub source: Source,
    pattern: String,
    roles: HashMap<String, HashMap<String, FieldRole>>,
    pub control: Arc<Control>,
    pub format: Option<String>,
    misfits: usize,
    files: BTreeMap<u32, String>,
    pub has_older: bool,
    pub loaded: bool,
    pub dead: bool,
    pub retrying: bool,
    pub live: bool,
}

pub(crate) struct Searching {
    pub number: u64,
    pub filter: Filter,
    pub from: usize,
    pub again: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Window {
    pub start: usize,
    pub end: usize,
    pub latest: bool,
    pub mark: Option<(LineId, usize)>,
}

impl Default for Window {
    fn default() -> Self {
        Self {
            start: 0,
            end: 0,
            latest: true,
            mark: None,
        }
    }
}

impl From<&Session> for Snapshot {
    fn from(session: &Session) -> Self {
        Self {
            store: session.store.clone(),
            markers: session.markers.clone(),
            levels: session.levels.clone(),
            fields: session.fields.clone(),
        }
    }
}

pub(crate) struct Session {
    pub project: ProjectId,
    selected: Option<Vec<SourceId>>,
    stream: bool,
    pub levels: LevelSet,
    pub store: Store,
    pub window: Window,
    pub trouble: Option<Problem>,
    pub markers: BTreeMap<LineId, Arc<str>>,
    pub fields: HashSet<Arc<str>>,
    pub sources: Vec<Running>,
    pub pending: Packed,
    pub pending_since: Option<Instant>,
    pub pending_first: Option<LineId>,
    pub view: Option<View>,
    pub searching: Option<Searching>,
    pub earlier: HashSet<u64>,
    pub loading_earlier: bool,
    pub arrived: i64,
    pub ready: bool,
    pub shown: u64,
    pub overview_due: Option<Instant>,
    pub overview_sent: Option<Instant>,
    pub overview_cost: Duration,
}

fn roles_of(
    workspace: &Workspace,
    project: ProjectId,
) -> HashMap<String, HashMap<String, FieldRole>> {
    let mut roles: HashMap<String, HashMap<String, FieldRole>> = HashMap::new();
    if let Some(project) = workspace.project(project) {
        for (key, role) in &project.roles {
            roles
                .entry(key.format.clone())
                .or_default()
                .insert(key.field.clone(), *role);
        }
    }
    roles
}

impl Running {
    fn start(
        source: Source,
        workspace: &Workspace,
        stream: bool,
        asked: bool,
        spawner: &mut Spawner,
    ) -> Self {
        spawner.next_epoch += 1;
        let epoch = spawner.next_epoch;
        let project = workspace.project(source.project);
        let pattern = project.map_or_else(String::new, |p| p.pattern.clone());
        let roles = roles_of(workspace, source.project);
        let control = Arc::new(Control::default());
        control
            .follow
            .store(stream && source.follow, Ordering::Relaxed);
        control.try_now.store(asked, Ordering::Relaxed);
        let job = Job {
            epoch,
            in_flight: spawner.in_flight.clone(),
            turns: spawner.turns.clone(),
            source: source.clone(),
            formats: spawner.formats.clone(),
            pattern: pattern.clone(),
            zone: spawner.zone,
            roles: roles.clone(),
            connections: spawner.connections.clone(),
            control: control.clone(),
            events: spawner.events.clone(),
        };
        let (events, alive) = (spawner.events.clone(), spawner.alive.clone());
        thread::spawn(move || {
            let _alive = alive;
            if catch_unwind(AssertUnwindSafe(|| job.run())).is_err() {
                let problem = Problem::new(
                    ProblemKind::Internal,
                    "Reading a source stopped unexpectedly.",
                    "Open it again.",
                );
                for message in [
                    FromReader::Problem(problem.clone()),
                    FromReader::Status(Status::Failed(problem)),
                    FromReader::Loaded,
                ] {
                    let _ = events.send(Event::Reader { epoch, message });
                }
            }
        });
        Self {
            epoch,
            source,
            pattern,
            roles,
            control,
            format: None,
            misfits: 0,
            files: BTreeMap::new(),
            has_older: false,
            loaded: false,
            dead: false,
            retrying: false,
            live: false,
        }
    }

    fn stale(&self, source: &Source, workspace: &Workspace) -> bool {
        let held = &self.source;
        if (
            &held.location,
            &held.folder,
            &held.name,
            &held.format,
            held.load,
        ) != (
            &source.location,
            &source.folder,
            &source.name,
            &source.format,
            source.load,
        ) {
            return true;
        }
        let pattern = workspace
            .project(source.project)
            .map_or("", |p| p.pattern.as_str());
        let roles = roles_of(workspace, source.project);
        match &self.format {
            Some(format) => {
                (format == CUSTOM_PATTERN && pattern != self.pattern)
                    || roles.get(format) != self.roles.get(format)
            }
            None => pattern != self.pattern || roles != self.roles,
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.control.cancel.store(true, Ordering::Relaxed);
    }
}

impl Session {
    pub fn new(project: ProjectId, selected: Option<Vec<SourceId>>, stream: bool) -> Self {
        Self {
            project,
            selected,
            stream,
            levels: LevelSet::default(),
            store: Store::default(),
            window: Window::default(),
            trouble: None,
            markers: BTreeMap::new(),
            fields: HashSet::new(),
            sources: Vec::new(),
            pending: Packed::default(),
            pending_since: None,
            pending_first: None,
            view: None,
            searching: None,
            earlier: HashSet::new(),
            loading_earlier: false,
            arrived: 0,
            ready: false,
            shown: 0,
            overview_due: None,
            overview_sent: None,
            overview_cost: Duration::ZERO,
        }
    }

    pub fn include(&mut self, source: SourceId) {
        if let Some(selected) = &mut self.selected {
            selected.push(source);
        }
    }

    pub fn lines(&self) -> Lines<'_> {
        Lines {
            store: &self.store,
            markers: &self.markers,
            levels: &self.levels,
            fields: &self.fields,
        }
    }

    pub fn update_view(&mut self, changed: usize) -> Option<usize> {
        let lines = Lines {
            store: &self.store,
            markers: &self.markers,
            levels: &self.levels,
            fields: &self.fields,
        };
        self.view.as_mut().map(|view| view.update(&lines, changed))
    }

    pub fn touched(&mut self, at: usize) {
        if let Some(searching) = &mut self.searching {
            searching.from = searching.from.min(at);
        }
    }

    pub fn outdated(&mut self) {
        if let Some(searching) = &mut self.searching {
            searching.again = true;
        }
    }

    pub fn prepend_view(&mut self, count: usize) -> usize {
        self.outdated();
        let lines = Lines {
            store: &self.store,
            markers: &self.markers,
            levels: &self.levels,
            fields: &self.fields,
        };
        self.view
            .as_mut()
            .map_or(0, |view| view.prepend(&lines, count))
    }

    pub fn reset_view(&mut self) -> Option<usize> {
        self.outdated();
        let lines = Lines {
            store: &self.store,
            markers: &self.markers,
            levels: &self.levels,
            fields: &self.fields,
        };
        self.view.as_mut().map(|view| {
            view.reset(&lines);
            view.update(&lines, 0)
        })
    }

    pub fn sync(&mut self, workspace: &Workspace, spawner: &mut Spawner) -> bool {
        self.levels = workspace
            .project(self.project)
            .map_or_else(LevelSet::default, |p| p.levels.clone());
        let desired: Vec<Source> = workspace
            .sources_of(self.project)
            .filter(|s| self.selected.as_ref().is_none_or(|ids| ids.contains(&s.id)))
            .cloned()
            .collect();
        let gone: Vec<SourceId> = self
            .sources
            .iter()
            .filter(|running| {
                !desired.iter().any(|source| {
                    source.id == running.source.id && !running.stale(source, workspace)
                })
            })
            .map(|running| running.source.id)
            .collect();
        let dropped = !gone.is_empty();
        for id in gone {
            self.drop_source(id);
        }
        let mut added = false;
        for source in desired {
            if self.sources.iter().all(|r| r.source.id != source.id) {
                self.sources.push(Running::start(
                    source,
                    workspace,
                    self.stream,
                    false,
                    spawner,
                ));
                added = true;
            }
        }
        if added {
            self.ready = false;
        }
        dropped
    }

    fn drop_source(&mut self, id: SourceId) {
        if let Some(at) = self.sources.iter().position(|r| r.source.id == id) {
            let running = self.sources.remove(at);
            self.earlier.remove(&running.epoch);
        }
        self.forget_lines(id);
    }

    pub fn forget_lines(&mut self, id: SourceId) {
        self.outdated();
        self.store.drop_source(id);
        self.pending.retain(|line| line.source != id);
        self.markers.retain(|after, _| after.source != id);
        self.overview_due.get_or_insert_with(Instant::now);
    }

    pub fn restart(
        &mut self,
        id: SourceId,
        workspace: &Workspace,
        asked: bool,
        spawner: &mut Spawner,
    ) {
        let Some(source) = workspace.source(id).cloned() else {
            return;
        };
        self.drop_source(id);
        self.sources.push(Running::start(
            source,
            workspace,
            self.stream,
            asked,
            spawner,
        ));
        self.ready = false;
    }

    pub fn running(&mut self, epoch: u64) -> Option<&mut Running> {
        self.sources.iter_mut().find(|r| r.epoch == epoch)
    }

    pub fn source(&self, id: SourceId) -> Option<&Running> {
        self.sources.iter().find(|r| r.source.id == id)
    }

    pub fn follow(&mut self, id: SourceId, on: bool) {
        if let Some(running) = self.sources.iter_mut().find(|r| r.source.id == id) {
            running.source.follow = on;
            running.control.follow.store(on, Ordering::Relaxed);
        }
    }

    pub fn disconnect(&mut self, id: SourceId, epoch: u64) -> Option<(Location, bool)> {
        let running = self.sources.iter_mut().find(|r| r.source.id == id)?;
        running.control.cancel.store(true, Ordering::Relaxed);
        self.earlier.remove(&running.epoch);
        let was_live = running.live;
        running.epoch = epoch;
        running.live = false;
        running.retrying = false;
        running.has_older = false;
        running.loaded = true;
        running.dead = true;
        self.overview_due.get_or_insert_with(Instant::now);
        Some((running.source.location.clone(), was_live))
    }

    pub fn skip(&self, file: FileId) {
        if let Some(running) = self.source(file.source) {
            lock(&running.control.skip).insert(file.file);
        }
    }

    pub fn queue(&mut self, lines: impl Into<Packed>) -> bool {
        let mut lines = lines.into();
        if let Err(problem) = self.store.stage(&mut lines) {
            self.trouble = Some(problem);
            return false;
        }
        let mut new_field = false;
        for name in lines.names() {
            if !self.fields.contains(name) {
                self.fields.insert(name.clone());
                new_field = true;
            }
        }
        self.pending_first = self.pending_first.into_iter().chain(lines.first()).min();
        self.pending.append(lines);
        self.pending_since.get_or_insert_with(Instant::now);
        new_field
    }

    pub fn take_pending(&mut self) -> Option<usize> {
        self.pending_since = None;
        self.pending_first = None;
        if self.pending.is_empty() {
            return None;
        }
        let pending = std::mem::take(&mut self.pending);
        let changed = self.store.add(pending).unwrap_or_else(|problem| {
            self.trouble = Some(problem);
            None
        });
        if let Some(at) = changed {
            self.touched(at);
            self.overview_due.get_or_insert_with(Instant::now);
        }
        changed
    }

    pub fn add_served(
        &mut self,
        source: SourceId,
        origin: &Arc<Origin>,
        pieces: &[(usize, Piece)],
    ) -> Option<usize> {
        let mut changed: Option<usize> = None;
        for (number, piece) in pieces {
            for name in &piece.names {
                if !self.fields.contains(name.as_str()) {
                    self.fields.insert(name.as_str().into());
                }
            }
            let block = Block {
                origin: origin.clone(),
                source,
                at: piece.block.clone(),
                piece: *number,
            };
            match self.store.add_served(Arc::new(block), piece) {
                Ok(at) => changed = changed.into_iter().chain(at).min(),
                Err(problem) => self.trouble = Some(problem),
            }
        }
        if let Some(at) = changed {
            self.touched(at);
            self.overview_due.get_or_insert_with(Instant::now);
        }
        changed
    }

    pub fn note_file(&mut self, epoch: u64, number: u32, name: String) {
        if let Some(running) = self.running(epoch) {
            running.files.insert(number, name);
        }
    }

    pub fn rotated(&mut self, epoch: u64, through: u32, shift: u32, first: u32) {
        if let Some(running) = self.running(epoch) {
            let numbered = running
                .files
                .range_mut(..=through)
                .map(|(_, name)| name)
                .filter(|name| dated(name).is_none());
            for name in numbered {
                let number = first + age(name, first) + shift - 1;
                let (base, _) = rotation(name);
                *name = format!("{base}.{number}");
            }
        }
    }

    pub fn live(&self) -> impl Iterator<Item = SourceId> + '_ {
        self.sources
            .iter()
            .filter(|running| running.live)
            .map(|running| running.source.id)
    }

    pub fn set_format(&mut self, epoch: u64, name: Option<String>, misfits: usize) {
        if let Some(running) = self.running(epoch) {
            running.format = name;
            running.misfits = misfits;
        }
    }

    pub fn overview(&self) -> Overview {
        let span = self
            .store
            .first()
            .zip(self.store.last())
            .map(|(first, last)| (first.at, last.at));
        let (start, end) = span.map_or((0, 0), |(start, end)| (start, end.saturating_add(1)));
        let width = (end.saturating_sub(start) / BINS).saturating_add(1);
        let count = (end.saturating_sub(start).max(1) as u64).div_ceil(width as u64) as usize;
        let errors: Vec<bool> = std::iter::once(false)
            .chain(self.store.severities().iter().map(|severity| {
                self.levels
                    .resolve(severity)
                    .is_some_and(|level| level.severity >= ERROR_SEVERITY)
            }))
            .collect();
        let mut tallies: Vec<(FileId, Tally)> = Vec::new();
        let mut last = 0;
        let together =
            |first: i64, last: i64| first.saturating_sub(start) / width == (last - start) / width;
        self.store.tally(together, |held| {
            let file = held.file;
            if tallies.get(last).is_none_or(|(held, _)| *held != file) {
                last = match tallies.iter().position(|(held, _)| *held == file) {
                    Some(found) => found,
                    None => {
                        let tally = Tally {
                            lines: 0,
                            start: held.first,
                            end: held.last,
                            bins: vec![Bin::default(); count],
                        };
                        tallies.push((file, tally));
                        tallies.len() - 1
                    }
                };
            }
            let tally = &mut tallies[last].1;
            tally.lines += held.lines;
            tally.start = tally.start.min(held.first);
            tally.end = tally.end.max(held.last);
            if let Some(bin) = tally
                .bins
                .get_mut((held.first.saturating_sub(start) / width) as usize)
            {
                let lines = held.lines as u32;
                bin.total += lines;
                bin.errors += lines * u32::from(errors[held.severity]);
            }
        });
        let files: HashMap<FileId, Tally> = tallies.into_iter().collect();
        let sources = self
            .sources
            .iter()
            .map(|running| SourceOverview {
                source: running.source.id,
                format: running.format.clone(),
                misfits: running.misfits,
                files: running
                    .files
                    .iter()
                    .map(|(number, name)| {
                        let file = FileId {
                            source: running.source.id,
                            file: *number,
                        };
                        let held = files.get(&file);
                        FileOverview {
                            file,
                            name: name.clone(),
                            lines: held.map_or(0, |tally| tally.lines),
                            start: held.map_or(0, |tally| tally.start),
                            end: held.map_or(0, |tally| tally.end),
                            bins: held.map_or_else(Vec::new, |tally| tally.bins.clone()),
                        }
                    })
                    .collect(),
            })
            .collect();
        Overview {
            span,
            has_earlier: self.sources.iter().any(|r| r.has_older),
            arrived: self.arrived,
            bin: width,
            sources,
        }
    }
}
