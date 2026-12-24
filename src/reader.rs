use std::{
    borrow::Cow,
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
    Assembler, CUSTOM_PATTERN, Days, FieldRole, FileId, FileInfo, FileSet, Format, Formats, Line,
    LineId, Load, Millis, ParsedField, PatternFormat, Place, Problem, ProblemKind, Reader, Source,
    Splitter, Status, age, dated, first_number, group_files, leading_clock, live_file, rotation,
    unpacked_name, without_codes,
};

use crate::{
    connect::{Connections, lock},
    engine::Event,
};

const BLOCK: usize = 64 * 1024;
const BATCH: usize = 2_000;
const HEAD: usize = 64;
const SAMPLE: usize = 20;
const HEADERS: usize = 3;
const EARLIER: usize = 10_000;
const IN_FLIGHT: usize = 16;
const QUIET: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_millis(200);
const GONE: Duration = Duration::from_secs(2);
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

    fn check(&self) -> Result<(), Problem> {
        if self.cancelled() {
            Err(cancelled())
        } else {
            Ok(())
        }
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
    missing: Option<Instant>,
    told_missing: bool,
}

fn longer(delay: u64) -> u64 {
    (delay * 2).min(LONGEST_RETRY)
}

fn cancelled() -> Problem {
    Problem::new(ProblemKind::Internal, "Stopped.", "")
}

pub(crate) fn now() -> Millis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as Millis)
}

fn compressed(name: &str) -> bool {
    [".gz", ".bz2", ".xz", ".zst", ".lz4"]
        .iter()
        .any(|extension| name.ends_with(extension))
}

fn jumpable(reader: &mut dyn Reader, file: &FileInfo) -> Result<Option<FileInfo>, Problem> {
    if !compressed(&file.name) {
        return Ok(Some(file.clone()));
    }
    Ok(reader.unpacked_size(file)?.map(|size| FileInfo {
        size,
        ..file.clone()
    }))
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
    control: &Control,
) -> Result<(u64, usize), Problem> {
    if wanted == 0 || end == 0 {
        return Ok((end, 0));
    }
    let mut buffer = vec![0; BLOCK];
    let (mut at, mut found) = (end, 0);
    while at > 0 {
        control.check()?;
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

fn likely(
    formats: &[Arc<dyn Format>],
    lines: &[Cow<'_, str>],
    file: &FileInfo,
) -> Option<Arc<dyn Format>> {
    let sample = &lines[..lines.len().min(SAMPLE)];
    let most = |fits: usize| fits > 0 && fits * 2 >= sample.len();
    let fits: Vec<_> = formats
        .iter()
        .map(|format| {
            let fits = sample
                .iter()
                .filter(|line| format.parse(line, file).is_some())
                .count();
            (format, fits)
        })
        .collect();
    let read_by_any = sample
        .iter()
        .filter(|line| formats.iter().any(|f| f.parse(line, file).is_some()))
        .count();
    let headed = || {
        let counted = formats.iter().map(|format| {
            let headers = lines
                .iter()
                .filter_map(|line| format.parse(line, file))
                .filter(|parsed| {
                    let level = |f: &ParsedField| f.role == FieldRole::Level;
                    parsed.at.is_some() && parsed.fields.iter().any(level)
                })
                .count();
            (format, headers)
        });
        counted
            .rev()
            .max_by_key(|(_, headers)| *headers)
            .filter(|(_, headers)| *headers >= HEADERS)
    };
    fits.iter()
        .find(|(_, fits)| most(*fits))
        .map(|(format, _)| *format)
        .or_else(|| {
            most(read_by_any)
                .then(|| fits.iter().rev().max_by_key(|(_, fits)| *fits))
                .flatten()
                .map(|(format, _)| *format)
        })
        .or_else(|| headed().map(|(format, _)| format))
        .cloned()
}

fn first_since(
    reader: &mut dyn Reader,
    file: &FileInfo,
    time_of: &dyn Fn(u64, &str) -> Option<Millis>,
    from: u64,
    cutoff: Millis,
    control: &Control,
) -> Result<u64, Problem> {
    let mut buffer = vec![0; BLOCK];
    let mut splitter = Splitter::at(from);
    let mut found = None;
    let mut look = |offset: u64, text: std::borrow::Cow<'_, str>| {
        let time = found.is_none().then(|| time_of(offset, &text)).flatten();
        if time.is_some_and(|time| time >= cutoff) {
            found = Some(offset);
        }
        found
    };
    let mut first = None;
    loop {
        control.check()?;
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
    time_of: &dyn Fn(u64, &str) -> Option<Millis>,
    cutoff: Millis,
    control: &Control,
) -> Result<u64, Problem> {
    let mut buffer = vec![0; BLOCK];
    let mut at = file.size;
    while at > 0 {
        control.check()?;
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
            if let Some(time) = time_of(offset, text.trim_end()) {
                if time < cutoff {
                    return first_since(reader, file, time_of, offset, cutoff, control);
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
            delay = longer(delay);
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

    fn pick_format(&self, reader: &mut dyn Reader, set: &FileSet) -> Result<Formats, Problem> {
        let custom = PatternFormat::new(&self.pattern)
            .ok()
            .map(|format| Arc::new(format) as Arc<dyn Format>);
        let all: Vec<_> = self.formats.iter().chain(&custom).cloned().collect();
        let others: Vec<_> = custom.iter().chain(&self.formats).cloned().collect();
        let chosen = self.source.format.as_ref().and_then(|name| {
            if name.eq_ignore_ascii_case(CUSTOM_PATTERN) {
                Some(custom.clone())
            } else {
                self.formats
                    .iter()
                    .find(|format| format.name().eq_ignore_ascii_case(name))
                    .cloned()
                    .map(Some)
            }
        });
        let mut buffer = vec![0; BLOCK];
        let mut sampled = None;
        for file in set.files.iter().rev().filter(|file| file.size > 0) {
            match fill(reader, file, 0, &mut buffer) {
                Ok(read) => {
                    sampled = Some((file, read));
                    break;
                }
                Err(problem) if problem.kind.can_retry() => return Err(problem),
                Err(_) => {}
            }
        }
        let Some((file, read)) = sampled else {
            return Ok(Formats::new(chosen.flatten(), others).by_days(true));
        };
        let text = String::from_utf8_lossy(&buffer[..read]);
        let lines: Vec<_> = text
            .lines()
            .map(without_codes)
            .filter(|line| !line.trim().is_empty() && !line.starts_with([' ', '\t']))
            .collect();
        let preferred = chosen.unwrap_or_else(|| likely(&all, &lines, file));
        let dated = preferred.as_ref().is_some_and(|format| {
            lines.iter().any(|line| {
                leading_clock(line).is_none()
                    && format.parse(line, file).is_some_and(|p| p.at.is_some())
            })
        });
        Ok(Formats::new(preferred, others).by_days(!dated))
    }

    fn assembler(&self, formats: Formats) -> Assembler {
        Assembler::new(self.source.id, formats, self.roles.clone())
    }

    fn load(&self, reader: &mut dyn Reader, set: &FileSet) -> Result<State, Problem> {
        let formats = self.pick_format(reader, set)?;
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
        let mut assembler = self.assembler(formats);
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
            if cutoff.is_some() || wanted != usize::MAX {
                match jumpable(reader, file) {
                    Ok(Some(whole)) => {
                        if let Some(cutoff) = cutoff {
                            if !assembler.is_undecided() {
                                self.survey(reader, &mut assembler, &whole, *number, 0)?;
                                let time_of = |offset, text: &str| {
                                    assembler.time_of(&whole, *number, offset, text)
                                };
                                start =
                                    start_of_time(reader, &whole, &time_of, cutoff, &self.control)?;
                            }
                        } else {
                            let (at, found) = start_of_last_lines(
                                reader,
                                &whole,
                                whole.size,
                                wanted,
                                &self.control,
                            )?;
                            start = at;
                            wanted = wanted.saturating_sub(found);
                        }
                    }
                    Ok(None) => {
                        if cutoff.is_none() {
                            wanted = 0;
                        }
                    }
                    Err(problem) if newest || problem.kind.can_retry() => return Err(problem),
                    Err(problem) => {
                        self.send(FromReader::Problem(problem));
                        continue;
                    }
                }
            }
            if let Err(problem) = self.survey(reader, &mut assembler, file, *number, start)
                && problem.kind.can_retry()
            {
                return Err(problem);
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
            assembler,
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
            missing: None,
            told_missing: false,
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

    fn survey(
        &self,
        reader: &mut dyn Reader,
        assembler: &mut Assembler,
        file: &FileInfo,
        number: u32,
        from: u64,
    ) -> Result<(), Problem> {
        if !assembler.counts_days() {
            return Ok(());
        }
        let end = assembler.days_from(number);
        if end.is_some_and(|end| from >= end) {
            return Ok(());
        }
        let next = assembler.next_begins(number);
        let bounded = FileInfo {
            modified: match (file.modified, next) {
                (Some(modified), Some(next)) => Some(modified.min(next)),
                (modified, next) => modified.or(next),
            },
            ..file.clone()
        };
        let mut days = Days::starting(from);
        let mut splitter = Splitter::at(from);
        let mut buffer = vec![0; BLOCK];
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
            splitter.push(&buffer[..read], |offset, text| {
                assembler.survey(&mut days, &bounded, offset, &text);
            });
        }
        splitter.finish(|offset, text| assembler.survey(&mut days, &bounded, offset, &text));
        assembler.add_days(number, days);
        Ok(())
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
        let from = splitter.position();
        self.survey(reader, &mut state.assembler, file, number, from)?;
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
        let set = self.listing(reader.files()?);
        let found = set.as_ref().and_then(|set| {
            let newest = live_file(&set.files, &self.source.name)?;
            Some((set, newest))
        });
        let Some((set, newest)) = found else {
            let current = &state.current.info;
            let archived = current.name != self.source.name
                && set
                    .as_ref()
                    .is_some_and(|set| set.files.iter().any(|f| f.path == current.path));
            if archived {
                state.missing = None;
                return Ok(());
            }
            self.missing(state);
            return Ok(());
        };
        state.missing = None;
        state.told_missing = false;
        if *newest == state.current.info && state.current.splitter.position() >= newest.size {
            return Ok(());
        }
        let undecided = state.assembler.is_undecided()
            && state.current.last.is_none()
            && state.current.tail.is_none()
            && newest.size > 0;
        if undecided {
            state.assembler = self.assembler(self.pick_format(reader, set)?);
        }
        let another = newest.path != state.current.info.path
            && set.files.iter().any(|f| f.path == state.current.info.path);
        let replaced = another
            || match (state.current.info.identity, newest.identity) {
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
        let Some(newest) = live_file(&set.files, &self.source.name) else {
            return Ok(());
        };
        self.rotate(reader, state, &set, newest.clone())
    }

    fn missing(&self, state: &mut State) {
        let since = *state.missing.get_or_insert_with(Instant::now);
        if !state.told_missing && since.elapsed() >= GONE {
            state.told_missing = true;
            self.send(FromReader::Problem(Problem::new(
                ProblemKind::NotFound,
                format!("{} is no longer there.", self.source.name),
                "Lines already loaded are kept. New ones appear if it comes back.",
            )));
        }
    }

    fn rotate(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        set: &FileSet,
        newest: FileInfo,
    ) -> Result<(), Problem> {
        let others = || set.files.iter().filter(|f| f.path != newest.path);
        let identity = state.current.info.identity;
        let mut moved = others()
            .find(|f| identity.is_some() && f.identity == identity)
            .cloned();
        if moved.is_none() && !state.current.head.is_empty() {
            for file in others().rev() {
                if !compressed(&file.name) && file.size < state.current.splitter.position() {
                    continue;
                }
                match head(reader, file) {
                    Ok(start) if start.starts_with(&state.current.head) => {
                        moved = Some(file.clone());
                        break;
                    }
                    Err(problem) if problem.kind.can_retry() => return Err(problem),
                    _ => {}
                }
            }
        }
        let was = state.current.info.name.clone();
        let renamed = moved.as_ref().filter(|file| file.name != was);
        let note = match (&moved, renamed) {
            (_, Some(file)) => format!("{was} became {}", file.name),
            (Some(_), None) => format!("{} started", newest.name),
            (None, None) => format!("{was} was truncated"),
        };
        let first = first_number(set.files.iter().map(|file| file.name.as_str()));
        let shift = renamed.map_or(0, |file| age(&file.name, first));
        let at = moved.as_ref().and_then(|file| dated(&file.name));
        if let Some(file) = renamed.filter(|_| at.is_some()) {
            self.send(FromReader::File {
                number: state.current.number,
                name: file.name.clone(),
            });
        }
        if let Some(file) = &moved {
            state.current.info = file.clone();
            self.read_current(reader, state)?;
        }
        self.finish_current(state);
        if let Some(last) = state.current.last {
            self.send(FromReader::Marker(last, note.into()));
        }
        let missed: Vec<_> = match &at {
            Some(at) => {
                let mut later: Vec<_> = others()
                    .filter_map(|f| Some((dated(&f.name)?.order, f)))
                    .filter(|(order, _)| *order > at.order)
                    .collect();
                later.sort_by_key(|(order, f)| {
                    (order.clone(), unpacked_name(&f.name) != f.name.as_str())
                });
                later.dedup_by(|a, b| a.0 == b.0);
                later.into_iter().map(|(_, f)| f).collect()
            }
            None => {
                let mut older: Vec<_> = others()
                    .filter(|f| (1..shift).contains(&age(&f.name, first)))
                    .collect();
                older.sort_by_key(|f| std::cmp::Reverse(age(&f.name, first)));
                older
            }
        };
        let through = state.current.number;
        let mut number = state.current.number;
        for file in missed {
            number += 1;
            self.send(FromReader::File {
                number,
                name: file.name.clone(),
            });
            let mut splitter = Splitter::at(0);
            match self.read_range(reader, state, file, number, &mut splitter, None) {
                Ok(_) => {}
                Err(problem) if problem.kind.can_retry() || self.control.cancelled() => {
                    return Err(problem);
                }
                Err(problem) => self.send(FromReader::Problem(problem)),
            }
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
        let base = unpacked_name(base);
        by_identity
            .or_else(|| {
                files.iter().find(|f| {
                    let (other, found) = rotation(&f.name);
                    unpacked_name(other) == base && found == number.map(|number| number + rotations)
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
            let found = jumpable(reader, &file).and_then(|whole| match whole {
                Some(whole) => {
                    let end = older.end.unwrap_or(whole.size);
                    let (start, found) =
                        start_of_last_lines(reader, &whole, end, wanted, &self.control)?;
                    Ok((start, found, Some(end)))
                }
                None => Ok((0, wanted, older.end)),
            });
            let (start, found, end) = match found {
                Ok(found) => found,
                Err(problem) if problem.kind.can_retry() || self.control.cancelled() => {
                    state.older.push(older);
                    return Err(problem);
                }
                Err(problem) => {
                    self.send(FromReader::Problem(problem));
                    continue;
                }
            };
            wanted = wanted.saturating_sub(found);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_double_up_to_a_minute() {
        let delays: Vec<u64> = std::iter::successors(Some(1), |d| Some(longer(*d)))
            .take(8)
            .collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
    }
}
