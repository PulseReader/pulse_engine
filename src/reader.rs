use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use pulse_core::{
    Assembler, CUSTOM_PATTERN, FieldRole, FileId, FileInfo, FileSet, Format, Line, LineId, Load,
    Millis, PatternFormat, Place, Problem, ProblemKind, Reader, Source, Splitter, Status, age,
    first_number, group_files, rotation,
};

use crate::{
    connect::{Connections, lock},
    engine::Event,
};

const BLOCK: usize = 64 * 1024;
const BATCH: usize = 2_000;
const HEAD: usize = 64;
const SAMPLE: usize = 20;
const EARLIER: usize = 10_000;
const IN_FLIGHT: usize = 16;
const QUIET: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_millis(200);
const LONGEST_RETRY: u64 = 60;

#[derive(Default)]
pub(crate) struct Control {
    pub cancel: AtomicBool,
    pub follow: AtomicBool,
    pub try_now: AtomicBool,
    pub earlier: AtomicUsize,
    pub skip: Mutex<HashSet<u32>>,
}

impl Control {
    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

pub(crate) enum FromReader {
    Lines(Vec<Arc<Line>>),
    Retract(LineId),
    Marker(LineId, Arc<str>),
    Rotated {
        through: u32,
        shift: u32,
        first: u32,
    },
    Status(Status),
    Format {
        name: Option<String>,
        misfits: usize,
    },
    File {
        number: u32,
        name: String,
    },
    Loaded,
    Earlier {
        more: bool,
    },
    Problem(Problem),
}

pub(crate) struct Job {
    pub epoch: u64,
    pub in_flight: Arc<AtomicUsize>,
    pub source: Source,
    pub formats: Vec<Arc<dyn Format>>,
    pub pattern: String,
    pub roles: HashMap<String, HashMap<String, FieldRole>>,
    pub connections: Arc<Connections>,
    pub control: Arc<Control>,
    pub events: mpsc::Sender<Event>,
}

struct Tracked {
    number: u32,
    info: FileInfo,
    head: Vec<u8>,
    splitter: Splitter,
    last: Option<LineId>,
    tail: Option<LineId>,
    grew_at: Instant,
}

#[derive(Clone)]
struct Older {
    number: u32,
    info: FileInfo,
    end: Option<u64>,
}

struct State {
    assembler: Assembler,
    current: Tracked,
    older: Vec<Older>,
    rotations: u32,
    batch: Vec<Arc<Line>>,
}

fn cancelled() -> Problem {
    Problem::new(ProblemKind::Internal, "Stopped.", "")
}

fn now() -> Millis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as Millis)
}

fn compressed(name: &str) -> bool {
    [".gz", ".bz2", ".xz", ".zst"]
        .iter()
        .any(|extension| name.ends_with(extension))
}

fn fill(
    reader: &mut dyn Reader,
    file: &FileInfo,
    from: u64,
    buffer: &mut [u8],
) -> Result<usize, Problem> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(file, from + filled as u64, &mut buffer[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

fn head(reader: &mut dyn Reader, file: &FileInfo) -> Result<Vec<u8>, Problem> {
    let mut head = vec![0; HEAD];
    let read = fill(reader, file, 0, &mut head)?;
    head.truncate(read);
    Ok(head)
}

fn start_of_last_lines(
    reader: &mut dyn Reader,
    file: &FileInfo,
    end: u64,
    wanted: usize,
) -> Result<(u64, usize), Problem> {
    if wanted == 0 || end == 0 {
        return Ok((end, 0));
    }
    let mut buffer = vec![0; BLOCK];
    let (mut at, mut found) = (end, 0);
    while at > 0 {
        let from = at.saturating_sub(BLOCK as u64);
        let read = fill(reader, file, from, &mut buffer[..(at - from) as usize])?;
        for ix in (0..read).rev() {
            let position = from + ix as u64;
            if buffer[ix] == b'\n' && position + 1 != end {
                found += 1;
                if found == wanted {
                    return Ok((position + 1, found));
                }
            }
        }
        at = from;
    }
    Ok((0, found + 1))
}

fn first_since(
    reader: &mut dyn Reader,
    file: &FileInfo,
    format: &dyn Format,
    from: u64,
    cutoff: Millis,
) -> Result<u64, Problem> {
    let mut buffer = vec![0; BLOCK];
    let mut splitter = Splitter::at(from);
    let mut found = None;
    let mut look = |offset: u64, text: std::borrow::Cow<'_, str>| {
        let time = found
            .is_none()
            .then(|| format.parse(&text, file))
            .flatten()
            .and_then(|parsed| parsed.at);
        if time.is_some_and(|time| time >= cutoff) {
            found = Some(offset);
        }
        found
    };
    let mut first = None;
    loop {
        let read = reader.read(file, splitter.position(), &mut buffer)?;
        if read == 0 {
            break;
        }
        splitter.push(&buffer[..read], |offset, text| first = look(offset, text));
        if let Some(first) = first {
            return Ok(first);
        }
    }
    splitter.finish(|offset, text| first = look(offset, text));
    Ok(first.unwrap_or(splitter.position()))
}

fn start_of_time(
    reader: &mut dyn Reader,
    file: &FileInfo,
    format: Option<&dyn Format>,
    cutoff: Millis,
) -> Result<u64, Problem> {
    let Some(format) = format else {
        return Ok(0);
    };
    let mut buffer = vec![0; BLOCK];
    let mut at = file.size;
    while at > 0 {
        at = at.saturating_sub(BLOCK as u64);
        let read = fill(reader, file, at, &mut buffer)?;
        let skip = if at == 0 {
            0
        } else {
            match buffer[..read].iter().position(|b| *b == b'\n') {
                Some(newline) => newline + 1,
                None => continue,
            }
        };
        let mut offset = at + skip as u64;
        for line in buffer[skip..read].split_inclusive(|b| *b == b'\n') {
            let text = String::from_utf8_lossy(line);
            if let Some(time) = format.parse(text.trim_end(), file).and_then(|p| p.at) {
                if time < cutoff {
                    return first_since(reader, file, format, offset, cutoff);
                }
                break;
            }
            offset += line.len() as u64;
        }
    }
    Ok(0)
}

impl Job {
    pub fn run(self) {
        let mut state = None;
        let mut delay = 1;
        let mut loaded = false;
        let mut used = None;
        while !self.control.cancelled() {
            let Err(problem) = self.attempt(&mut used, &mut state, &mut loaded, &mut delay) else {
                return;
            };
            if self.control.cancelled() {
                return;
            }
            if !problem.kind.can_retry() {
                self.send(FromReader::Problem(problem.clone()));
                self.status(Status::Failed(problem));
                if !loaded {
                    self.send(FromReader::Loaded);
                }
                return;
            }
            if let Some(place) = used.take() {
                self.connections.forget(&self.source.location, &place);
            }
            if !loaded {
                state = None;
                self.send(FromReader::Loaded);
            }
            self.status(Status::Retrying {
                at: now() + delay as Millis * 1_000,
            });
            self.pause(Duration::from_secs(delay));
            delay = (delay * 2).min(LONGEST_RETRY);
        }
    }

    fn pause(&self, length: Duration) {
        let start = Instant::now();
        while start.elapsed() < length
            && !self.control.cancelled()
            && !self.control.try_now.swap(false, Ordering::Relaxed)
        {
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn send(&self, message: FromReader) {
        let sent = self.events.send(Event::Reader {
            epoch: self.epoch,
            message,
        });
        if sent.is_err() {
            self.control.cancel.store(true, Ordering::Relaxed);
        }
    }

    fn status(&self, status: Status) {
        self.send(FromReader::Status(status));
    }

    fn flush(&self, state: &mut State) {
        if !state.batch.is_empty() {
            while self.in_flight.load(Ordering::Relaxed) >= IN_FLIGHT && !self.control.cancelled() {
                thread::sleep(Duration::from_millis(1));
            }
            self.in_flight.fetch_add(1, Ordering::Relaxed);
            self.send(FromReader::Lines(std::mem::take(&mut state.batch)));
        }
        self.send(FromReader::Format {
            name: state.assembler.format_name().map(str::to_string),
            misfits: state.assembler.misfits(),
        });
    }

    fn listing(&self, files: Vec<FileInfo>) -> Option<FileSet> {
        group_files(files)
            .into_iter()
            .find(|set| set.name == self.source.name)
    }

    fn attempt(
        &self,
        used: &mut Option<Arc<dyn Place>>,
        state: &mut Option<State>,
        loaded: &mut bool,
        delay: &mut u64,
    ) -> Result<(), Problem> {
        let place = used
            .insert(self.connections.place(&self.source.location)?)
            .clone();
        let set = self
            .listing(place.list(&self.source.folder)?)
            .ok_or_else(|| {
                Problem::new(
                    ProblemKind::NotFound,
                    format!("{} isn’t in {}.", self.source.name, self.source.folder),
                    "Check that the file still exists.",
                )
            })?;
        let mut reader = place.reader(&set)?;
        if state.is_none() {
            self.status(Status::Loading);
            *state = Some(self.load(reader.as_mut(), &set)?);
        }
        let Some(state) = state else {
            return Ok(());
        };
        if !*loaded {
            if !self.control.follow.load(Ordering::Relaxed) {
                self.show_tail(state);
            }
            *loaded = true;
            self.send(FromReader::Loaded);
        }
        *delay = 1;
        let mut following = None;
        loop {
            if self.control.cancelled() {
                return Ok(());
            }
            if self.control.earlier.load(Ordering::Relaxed) > 0 {
                self.load_earlier(reader.as_mut(), state)?;
                self.control.earlier.fetch_sub(1, Ordering::Relaxed);
            }
            let follow = self.control.follow.load(Ordering::Relaxed);
            if follow {
                self.poll(reader.as_mut(), state)?;
                if state.current.grew_at.elapsed() >= QUIET {
                    self.show_tail(state);
                }
            }
            if following != Some(follow) {
                following = Some(follow);
                if !follow {
                    self.show_tail(state);
                }
                self.status(if follow {
                    Status::Following
                } else {
                    Status::Stopped
                });
            }
            reader.wait(WAIT);
        }
    }

    fn pick_format(
        &self,
        reader: &mut dyn Reader,
        set: &FileSet,
    ) -> Result<Option<Arc<dyn Format>>, Problem> {
        let custom = PatternFormat::new(&self.pattern)
            .ok()
            .map(|format| Arc::new(format) as Arc<dyn Format>);
        if let Some(name) = &self.source.format {
            if name.eq_ignore_ascii_case(CUSTOM_PATTERN) {
                return Ok(custom);
            }
            let chosen = self
                .formats
                .iter()
                .find(|format| format.name().eq_ignore_ascii_case(name));
            if let Some(chosen) = chosen {
                return Ok(Some(chosen.clone()));
            }
        }
        let Some(file) = set.files.iter().rev().find(|file| file.size > 0) else {
            return Ok(None);
        };
        let mut buffer = vec![0; BLOCK];
        let read = fill(reader, file, 0, &mut buffer)?;
        let text = String::from_utf8_lossy(&buffer[..read]);
        let sample: Vec<_> = text
            .lines()
            .filter(|line| !line.trim().is_empty())
            .take(SAMPLE)
            .collect();
        Ok(self
            .formats
            .iter()
            .chain(custom.iter())
            .find(|format| {
                let fits = sample
                    .iter()
                    .filter(|line| format.parse(line, file).is_some())
                    .count();
                fits > 0 && fits * 2 >= sample.len()
            })
            .cloned())
    }

    fn assembler(&self, format: Option<Arc<dyn Format>>) -> Assembler {
        let roles = format
            .as_ref()
            .and_then(|format| self.roles.get(format.name()))
            .cloned()
            .unwrap_or_default();
        Assembler::new(self.source.id, format, roles)
    }

    fn load(&self, reader: &mut dyn Reader, set: &FileSet) -> Result<State, Problem> {
        let format = self.pick_format(reader, set)?;
        let count = set.files.len() as u32;
        let numbered: Vec<_> = set
            .files
            .iter()
            .enumerate()
            .map(|(ix, file)| (FileId::NEWEST + 1 + ix as u32 - count, file.clone()))
            .collect();
        for (number, file) in &numbered {
            self.send(FromReader::File {
                number: *number,
                name: file.name.clone(),
            });
        }
        let cutoff = match self.source.load {
            Load::Last(length) => Some(now() - length),
            _ => None,
        };
        let mut wanted = match self.source.load {
            Load::LastLines(lines) => lines,
            _ => usize::MAX,
        };
        let mut plan = Vec::new();
        let mut older = Vec::new();
        for (ix, (number, file)) in numbered.iter().enumerate().rev() {
            let newest = ix + 1 == numbered.len();
            let stale = cutoff.is_some_and(|cutoff| file.modified.is_some_and(|at| at < cutoff));
            if !newest && (wanted == 0 || stale) {
                older.push(Older {
                    number: *number,
                    info: file.clone(),
                    end: None,
                });
                continue;
            }
            let mut start = 0;
            if compressed(&file.name) {
                if cutoff.is_none() && wanted != usize::MAX {
                    wanted = 0;
                }
            } else if let Some(cutoff) = cutoff {
                start = start_of_time(reader, file, format.as_deref(), cutoff)?;
            } else if wanted != usize::MAX {
                let (at, found) = start_of_last_lines(reader, file, file.size, wanted)?;
                start = at;
                wanted = wanted.saturating_sub(found);
            }
            if start > 0 {
                older.push(Older {
                    number: *number,
                    info: file.clone(),
                    end: Some(start),
                });
                wanted = 0;
            }
            plan.push((*number, file.clone(), start, newest));
        }
        older.reverse();
        let Some((number, info)) = numbered.last().cloned() else {
            return Err(cancelled());
        };
        let start = plan.first().map_or(0, |first| first.2);
        let mut state = State {
            assembler: self.assembler(format),
            current: Tracked {
                number,
                head: head(reader, &info)?,
                info,
                splitter: Splitter::at(start),
                last: None,
                tail: None,
                grew_at: Instant::now(),
            },
            older,
            rotations: 0,
            batch: Vec::new(),
        };
        for (number, file, start, newest) in plan.into_iter().rev() {
            if newest {
                self.read_current(reader, &mut state)?;
                continue;
            }
            let mut splitter = Splitter::at(start);
            match self.read_range(reader, &mut state, &file, number, &mut splitter, None) {
                Ok(last) => state.current.last = last.or(state.current.last),
                Err(problem) if problem.kind.can_retry() || self.control.cancelled() => {
                    return Err(problem);
                }
                Err(problem) => self.send(FromReader::Problem(problem)),
            }
        }
        self.flush(&mut state);
        self.send(FromReader::Earlier {
            more: !state.older.is_empty(),
        });
        Ok(state)
    }

    fn read_range(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        number: u32,
        splitter: &mut Splitter,
        end: Option<u64>,
    ) -> Result<Option<LineId>, Problem> {
        let mut buffer = vec![0; BLOCK];
        let mut last = None;
        loop {
            if self.control.cancelled() {
                return Err(cancelled());
            }
            let room = end.map_or(BLOCK as u64, |end| {
                end.saturating_sub(splitter.position()).min(BLOCK as u64)
            });
            let read = reader.read(file, splitter.position(), &mut buffer[..room as usize])?;
            if read == 0 {
                break;
            }
            let State {
                assembler, batch, ..
            } = state;
            splitter.push(&buffer[..read], |offset, text| {
                assembler.push(file, number, offset, &text, batch);
            });
            last = self.hand_over(state).or(last);
        }
        let State {
            assembler, batch, ..
        } = state;
        splitter.finish(|offset, text| assembler.push(file, number, offset, &text, batch));
        assembler.end(file, batch);
        Ok(self.hand_over(state).or(last))
    }

    fn hand_over(&self, state: &mut State) -> Option<LineId> {
        let last = state.batch.last().map(|line| line.id);
        if state.batch.len() >= BATCH {
            self.flush(state);
        }
        last
    }

    fn read_current(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        let mut buffer = vec![0; BLOCK];
        loop {
            if self.control.cancelled() {
                return Err(cancelled());
            }
            let position = state.current.splitter.position();
            let read = reader.read(&state.current.info, position, &mut buffer)?;
            if read == 0 {
                break;
            }
            let current = &state.current;
            if current.info.identity.is_none()
                && !current.head.is_empty()
                && !head(reader, &current.info)?.starts_with(&current.head)
            {
                break;
            }
            self.retract(state);
            state.current.grew_at = Instant::now();
            let State {
                assembler,
                batch,
                current,
                ..
            } = state;
            let (file, number) = (&current.info, current.number);
            current.splitter.push(&buffer[..read], |offset, text| {
                assembler.push(file, number, offset, &text, batch);
            });
            state.current.last = state
                .batch
                .last()
                .map(|line| line.id)
                .or(state.current.last);
            self.hand_over(state);
        }
        if state.current.head.len() < HEAD {
            let fresh = head(reader, &state.current.info)?;
            if fresh.starts_with(&state.current.head) {
                state.current.head = fresh;
            }
        }
        state.assembler.end(&state.current.info, &mut state.batch);
        Ok(())
    }

    fn retract(&self, state: &mut State) {
        if let Some(tail) = state.current.tail.take() {
            self.flush(state);
            self.send(FromReader::Retract(tail));
        }
    }

    fn show_tail(&self, state: &mut State) {
        if state.current.tail.is_some() || !state.current.splitter.pending() {
            return;
        }
        self.flush(state);
        let State {
            assembler,
            batch,
            current,
            ..
        } = state;
        let (file, number) = (&current.info, current.number);
        current
            .splitter
            .clone()
            .finish(|offset, text| assembler.push(file, number, offset, &text, batch));
        assembler.end(file, batch);
        current.tail = batch.last().map(|line| line.id);
        self.flush(state);
    }

    fn finish_current(&self, state: &mut State) {
        self.retract(state);
        let State {
            assembler,
            batch,
            current,
            ..
        } = state;
        let (file, number) = (&current.info, current.number);
        current
            .splitter
            .finish(|offset, text| assembler.push(file, number, offset, &text, batch));
        assembler.end(file, batch);
        current.last = batch.last().map(|line| line.id).or(current.last);
        self.flush(state);
    }

    fn poll(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        let files = reader.files()?;
        let Some(set) = self.listing(files) else {
            return Ok(());
        };
        let Some(newest) = set.files.iter().find(|f| f.name == self.source.name) else {
            return Ok(());
        };
        if *newest == state.current.info && state.current.splitter.position() >= newest.size {
            return Ok(());
        }
        let undecided = state.assembler.format_name().is_none()
            && state.current.last.is_none()
            && state.current.tail.is_none()
            && newest.size > 0;
        if undecided && let Some(format) = self.pick_format(reader, &set)? {
            state.assembler = self.assembler(Some(format));
        }
        let replaced = match (state.current.info.identity, newest.identity) {
            (Some(old), Some(new)) => old != new,
            _ => false,
        };
        let same_start = replaced || head(reader, newest)?.starts_with(&state.current.head);
        let shrunk = newest.size < state.current.splitter.position();
        if !replaced && same_start && !shrunk {
            let grew = newest.size > state.current.splitter.position();
            state.current.info = newest.clone();
            if grew {
                self.read_current(reader, state)?;
                self.flush(state);
            }
            return Ok(());
        }
        let Some(set) = self.listing(reader.files()?) else {
            return Ok(());
        };
        let Some(newest) = set.files.iter().find(|f| f.name == self.source.name) else {
            return Ok(());
        };
        self.rotate(reader, state, &set, newest.clone())
    }

    fn rotate(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        set: &FileSet,
        newest: FileInfo,
    ) -> Result<(), Problem> {
        let others = || set.files.iter().filter(|f| f.name != self.source.name);
        let identity = state.current.info.identity;
        let mut moved = others()
            .find(|f| identity.is_some() && f.identity == identity)
            .cloned();
        if moved.is_none() && !state.current.head.is_empty() {
            for file in others().rev() {
                if (compressed(&file.name) || file.size >= state.current.splitter.position())
                    && head(reader, file)?.starts_with(&state.current.head)
                {
                    moved = Some(file.clone());
                    break;
                }
            }
        }
        let note = match &moved {
            Some(file) => format!("{} became {}", self.source.name, file.name),
            None => format!("{} was truncated", self.source.name),
        };
        let first = first_number(set.files.iter().map(|file| file.name.as_str()));
        let shift = moved.as_ref().map_or(0, |file| age(&file.name, first));
        if let Some(file) = &moved {
            state.current.info = file.clone();
            self.read_current(reader, state)?;
        }
        self.finish_current(state);
        if let Some(last) = state.current.last {
            self.send(FromReader::Marker(last, note.into()));
        }
        let mut missed: Vec<_> = others()
            .filter(|f| (1..shift).contains(&age(&f.name, first)))
            .collect();
        missed.sort_by_key(|f| std::cmp::Reverse(age(&f.name, first)));
        let through = state.current.number;
        let mut number = state.current.number;
        for file in missed {
            number += 1;
            self.send(FromReader::File {
                number,
                name: file.name.clone(),
            });
            let mut splitter = Splitter::at(0);
            self.read_range(reader, state, file, number, &mut splitter, None)?;
        }
        number += 1;
        self.send(FromReader::File {
            number,
            name: newest.name.clone(),
        });
        state.current = Tracked {
            number,
            head: head(reader, &newest)?,
            info: newest,
            splitter: Splitter::at(0),
            last: state.current.last,
            tail: None,
            grew_at: Instant::now(),
        };
        state.rotations += shift;
        if shift > 0 {
            self.send(FromReader::Rotated {
                through,
                shift,
                first,
            });
        }
        self.read_current(reader, state)?;
        self.flush(state);
        Ok(())
    }

    fn find_older(&self, files: &[FileInfo], older: &Older, rotations: u32) -> Option<FileInfo> {
        let by_identity = older
            .info
            .identity
            .and_then(|identity| files.iter().find(|f| f.identity == Some(identity)));
        let (base, number) = rotation(&older.info.name);
        by_identity
            .or_else(|| {
                files.iter().find(|f| {
                    let (other, found) = rotation(&f.name);
                    other == base && found == number.map(|number| number + rotations)
                })
            })
            .cloned()
    }

    fn load_earlier(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        let files = reader.files()?;
        let mut wanted = EARLIER;
        state.assembler.forget_parent();
        while wanted > 0 {
            let Some(mut older) = state.older.pop() else {
                break;
            };
            if lock(&self.control.skip).contains(&older.number) {
                continue;
            }
            let Some(file) = self.find_older(&files, &older, state.rotations) else {
                continue;
            };
            let end = older.end.unwrap_or(file.size);
            let (start, found) = if compressed(&file.name) {
                (0, wanted)
            } else {
                start_of_last_lines(reader, &file, end, wanted)?
            };
            wanted = wanted.saturating_sub(found);
            let end = (!compressed(&file.name)).then_some(end);
            let mut splitter = Splitter::at(start);
            let number = older.number;
            let read = self.read_range(reader, state, &file, number, &mut splitter, end);
            if let Err(problem) = read {
                state.older.push(older);
                return Err(problem);
            }
            if start > 0 {
                older.end = Some(start);
                state.older.push(older);
            }
        }
        state.assembler.forget_parent();
        self.flush(state);
        self.send(FromReader::Earlier {
            more: !state.older.is_empty(),
        });
        Ok(())
    }
}
