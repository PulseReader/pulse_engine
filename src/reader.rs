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
    Assembler, BlockAt, CUSTOM_PATTERN, Cutter, Days, EVERY_FILE, FieldRole, FileId, FileInfo,
    FileSet, Format, Formats, INDEX_OVER, IndexRequest, Line, LineId, Load, Location, Millis,
    Offer, ParsedField, PatternFormat, Piece, Place, Problem, ProblemKind, Reader, Source,
    Splitter, Status, age, dated, every_file, first_number, group_files, leading_clock, live_file,
    rotation, unpacked_name, without_codes,
};

use rayon::prelude::*;

use crate::{
    blocks::{BLOCK_LINES, Block, Origin},
    bulk::{LARGE, pieces, windows},
    connect::{Connections, lock},
    engine::Event,
    store::Packed,
    turns::{Turn, Turns},
};

const BLOCK: usize = 64 * 1024;
const BATCH: usize = 2_000;
const HEAD: usize = 64;
const SAMPLE: usize = 20;
const HEADERS: usize = 3;
const EARLIER: usize = 10_000;
const ENTRY_WITHIN: u64 = 1024 * 1024;
const UNPACKED_TO_LOOK_BACK: u64 = 16 * 1024 * 1024;
const LONG: u64 = 64 * 1024 * 1024;
const IN_FLIGHT: usize = 4 * 1024 * 1024;
const QUIET: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_millis(200);
const GONE: Duration = Duration::from_secs(2);
const LONGEST_RETRY: u64 = 60;
const SHOWN_EVERY: Duration = Duration::from_secs(1);
const MOST_FILES: usize = 5_000;
const ADDED_EVERY: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(crate) struct Control {
    pub cancel: AtomicBool,
    pub follow: AtomicBool,
    pub arriving: AtomicBool,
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
    Lines(Packed),
    Arrived(i64),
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
    Reset,
    Served {
        origin: Arc<Origin>,
        pieces: Vec<(usize, Piece)>,
    },
    Earlier {
        more: bool,
    },
    Problem(Problem),
    ConnectFailed(Problem),
}

pub(crate) struct Job {
    pub epoch: u64,
    pub in_flight: Arc<AtomicUsize>,
    pub turns: Arc<Turns>,
    pub source: Source,
    pub formats: Vec<Arc<dyn Format>>,
    pub pattern: String,
    pub zone: Millis,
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
    indexed: bool,
    reload: bool,
    every: Every,
}

#[derive(Default)]
struct Every {
    seen: HashMap<String, FileInfo>,
    read: HashMap<String, Tracked>,
    newest: u32,
    checked: Option<Instant>,
}

fn longer(delay: u64) -> u64 {
    (delay * 2).min(LONGEST_RETRY)
}

fn about_connecting(kind: ProblemKind) -> bool {
    matches!(
        kind,
        ProblemKind::Unreachable
            | ProblemKind::ConnectionLost
            | ProblemKind::SignInRefused
            | ProblemKind::ServerKeyChanged
    )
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

fn start_of_entry(
    reader: &mut dyn Reader,
    file: &FileInfo,
    start: u64,
    assembler: &Assembler,
    control: &Control,
) -> Result<u64, Problem> {
    if start == 0 || begins_at(reader, file, start, assembler)? {
        return Ok(start);
    }
    let found = record_before(reader, file, start, assembler, control)?;
    Ok(found.map_or(start, |(at, _)| at))
}

fn text_of(line: &[u8]) -> Cow<'_, str> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    String::from_utf8_lossy(line)
}

fn begins_at(
    reader: &mut dyn Reader,
    file: &FileInfo,
    at: u64,
    assembler: &Assembler,
) -> Result<bool, Problem> {
    if assembler.is_undecided() {
        return Ok(true);
    }
    let mut buffer = vec![0; BLOCK];
    let read = fill(reader, file, at, &mut buffer)?;
    Ok(buffer[..read]
        .split_inclusive(|byte| *byte == b'\n')
        .next()
        .is_none_or(|line| assembler.begins_a_record(file, &text_of(line))))
}

fn record_before(
    reader: &mut dyn Reader,
    file: &FileInfo,
    end: u64,
    assembler: &Assembler,
    control: &Control,
) -> Result<Option<(u64, String)>, Problem> {
    let mut buffer = Vec::new();
    let mut size = BLOCK as u64;
    loop {
        control.check()?;
        let from = end.saturating_sub(size);
        buffer.resize((end - from) as usize, 0);
        let read = fill(reader, file, from, &mut buffer)?;
        let mut at = read;
        for line in buffer[..read].split_inclusive(|byte| *byte == b'\n').rev() {
            at -= line.len();
            if at == 0 && from > 0 {
                break;
            }
            let text = text_of(line);
            if assembler.begins_a_record(file, &text) {
                return Ok(Some((from + at as u64, text.into_owned())));
            }
        }
        if from == 0 || size >= ENTRY_WITHIN {
            return Ok(None);
        }
        size *= 4;
    }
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
        let mut asked = self.control.try_now.swap(false, Ordering::Relaxed);
        while !self.control.cancelled() {
            let Err(problem) =
                self.attempt(&mut used, &mut state, &mut loaded, &mut delay, &mut asked)
            else {
                return;
            };
            if self.control.cancelled() {
                return;
            }
            let told = asked && about_connecting(problem.kind);
            if told {
                self.send(FromReader::ConnectFailed(problem.clone()));
            }
            if !problem.kind.can_retry() {
                if !told {
                    self.send(FromReader::Problem(problem.clone()));
                }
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
            asked = self.pause(Duration::from_secs(delay));
            delay = longer(delay);
        }
    }

    fn pause(&self, length: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < length && !self.control.cancelled() {
            if self.control.try_now.swap(false, Ordering::Relaxed) {
                return true;
            }
            thread::sleep(Duration::from_millis(20));
        }
        false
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

    fn send_lines(&self, lines: Packed) {
        if lines.is_empty() {
            return;
        }
        while self.in_flight.load(Ordering::Relaxed) >= IN_FLIGHT && !self.control.cancelled() {
            thread::sleep(Duration::from_millis(1));
        }
        self.in_flight.fetch_add(lines.size(), Ordering::Relaxed);
        let count = lines.len() as i64;
        self.send(FromReader::Lines(lines));
        self.arrived(count);
    }

    fn arrived(&self, lines: i64) {
        if self.control.arriving.load(Ordering::Relaxed) {
            self.send(FromReader::Arrived(lines));
        }
    }

    fn flush(&self, state: &mut State) {
        self.send_lines(std::mem::take(&mut state.batch).into());
        self.send(FromReader::Format {
            name: state.assembler.format_name().map(str::to_string),
            misfits: state.assembler.misfits(),
        });
    }

    fn every(&self) -> bool {
        self.source.name == EVERY_FILE
    }

    fn listing(&self, files: Vec<FileInfo>) -> Option<FileSet> {
        if self.every() {
            return (!files.is_empty()).then(|| every_file(files));
        }
        group_files(files)
            .into_iter()
            .find(|set| set.name == self.source.name)
    }

    fn nothing_there(&self) -> Problem {
        let folder = &self.source.folder;
        let what = match (self.every(), folder.is_empty()) {
            (true, true) => "No log files are in the bucket.".into(),
            (true, false) => format!("No log files are in {folder}."),
            (false, _) => format!("{} isn’t in {folder}.", self.source.name),
        };
        Problem::new(
            ProblemKind::NotFound,
            what,
            "Check that the file still exists.",
        )
    }

    fn attempt(
        &self,
        used: &mut Option<Arc<dyn Place>>,
        state: &mut Option<State>,
        loaded: &mut bool,
        delay: &mut u64,
        asked: &mut bool,
    ) -> Result<(), Problem> {
        let place = used
            .insert(self.connections.place(&self.source.location)?)
            .clone();
        let files = if self.every() {
            place.list_all(&self.source.folder)?
        } else {
            place.list(&self.source.folder)?
        };
        let set = self.listing(files).ok_or_else(|| self.nothing_there())?;
        let mut reader = place.reader_in(&self.source.folder, &set)?;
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
        *asked = false;
        self.control.try_now.store(false, Ordering::Relaxed);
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
                self.control.arriving.store(true, Ordering::Relaxed);
                let polled = self.poll(reader.as_mut(), state);
                self.control.arriving.store(false, Ordering::Relaxed);
                polled?;
                if state.reload {
                    let set = self.listing(reader.files()?);
                    if let Some(set) = set {
                        self.send(FromReader::Reset);
                        *state = self.load(reader.as_mut(), &set)?;
                    }
                }
                if state.current.grew_at.elapsed() >= QUIET {
                    self.control.arriving.store(true, Ordering::Relaxed);
                    self.show_tail(state);
                    self.control.arriving.store(false, Ordering::Relaxed);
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
        let skipped = set.files.len().saturating_sub(MOST_FILES);
        if skipped > 0 {
            self.send(FromReader::Problem(Problem::new(
                ProblemKind::Unreadable,
                format!(
                    "Only the newest {MOST_FILES} of {} files are read.",
                    set.files.len()
                ),
                "Open a folder further down to see the older ones.",
            )));
        }
        let files = &set.files[skipped..];
        let count = files.len() as u32;
        let numbered: Vec<_> = files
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
                            start = start_of_entry(reader, &whole, at, &assembler, &self.control)?;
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
            indexed: false,
            reload: false,
            every: Every::default(),
        };
        if self.every() {
            state.every.newest = state.current.number;
            state.every.seen = set
                .files
                .iter()
                .map(|file| (file.path.clone(), file.clone()))
                .collect();
        }
        if !self.every()
            && let Some((_, file, start, _)) = plan.last()
        {
            let earlier = &state.older;
            self.join_to_earlier(
                reader,
                &mut state.assembler,
                (file, *start),
                earlier,
                |older| Some(older.info.clone()),
            )?;
        }
        for (number, file, start, newest) in plan.into_iter().rev() {
            let served = match start {
                0 => self.read_served(reader, &mut state, &file, number)?,
                _ => None,
            };
            if newest {
                if let Some(end) = served {
                    state.current.splitter = Splitter::at(end);
                }
                if self.every() {
                    state.assembler.forget_parent();
                }
                self.read_current(reader, &mut state)?;
                continue;
            }
            if served.is_some() {
                continue;
            }
            let mut splitter = Splitter::at(start);
            if self.every() {
                state.assembler.forget_parent();
            }
            match self.read_range(reader, &mut state, &file, number, &mut splitter, None) {
                Ok(last) => {
                    state.current.last = last.or(state.current.last);
                    self.remember(reader, &mut state, &file, number, splitter)?;
                }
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
        let mut from = from;
        if self.is_large(file, from, end) {
            let until = end.unwrap_or(u64::MAX);
            from = windows(reader, file, from, until, |offset, bytes| {
                self.control.check()?;
                let noted: Vec<Vec<_>> = pieces(bytes, |_| true)
                    .into_par_iter()
                    .map(|piece| {
                        let mut noted = Vec::new();
                        let mut splitter = Splitter::at(offset + piece.start as u64);
                        splitter.push(&bytes[piece], |offset, text| {
                            if let Some((clock, at)) = assembler.clock_of(&bounded, &text) {
                                noted.push((offset, clock, at));
                            }
                        });
                        noted
                    })
                    .collect();
                for (offset, clock, at) in noted.into_iter().flatten() {
                    days.note(offset, clock, at);
                }
                Ok(())
            })?;
        }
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

    fn join_to_earlier(
        &self,
        reader: &mut dyn Reader,
        assembler: &mut Assembler,
        (file, start): (&FileInfo, u64),
        earlier: &[Older],
        found: impl Fn(&Older) -> Option<FileInfo>,
    ) -> Result<(), Problem> {
        if earlier.is_empty() || begins_at(reader, file, start, assembler)? {
            return Ok(());
        }
        let mut searched = 0;
        for older in earlier.iter().rev() {
            let Some(file) = found(older) else {
                break;
            };
            if compressed(&file.name) && file.size > UNPACKED_TO_LOOK_BACK {
                break;
            }
            let looked = jumpable(reader, &file).and_then(|whole| {
                let Some(whole) = whole else {
                    return Ok(None);
                };
                let end = older.end.unwrap_or(whole.size);
                let record = record_before(reader, &whole, end, assembler, &self.control)?;
                if let Some((at, _)) = &record {
                    self.survey(reader, assembler, &whole, older.number, *at)?;
                }
                Ok(Some((whole, end, record)))
            });
            match looked {
                Ok(Some((whole, _, Some((at, text))))) => {
                    let mut one = assembler.fork();
                    one.push(&whole, older.number, at, &text, &mut Vec::new());
                    assembler.resume(one.parent());
                    break;
                }
                Ok(Some((_, end, None))) if searched + end < ENTRY_WITHIN => searched += end,
                Err(problem) if problem.kind.can_retry() || self.control.cancelled() => {
                    return Err(problem);
                }
                _ => break,
            }
        }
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
        let _turn = self.turn_for_all(file, from, end)?;
        let (reached, mut last) = self.read_together(reader, state, file, number, from, end)?;
        if reached > from {
            *splitter = Splitter::at(reached);
        }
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

    fn turn(&self) -> Result<Option<Turn>, Problem> {
        if matches!(self.source.location, Location::Server(_)) {
            return Ok(None);
        }
        match self.turns.take(|| self.control.cancelled()) {
            Some(turn) => Ok(Some(turn)),
            None => Err(cancelled()),
        }
    }

    fn turn_for_all(
        &self,
        file: &FileInfo,
        from: u64,
        end: Option<u64>,
    ) -> Result<Option<Turn>, Problem> {
        if end.unwrap_or(file.size).saturating_sub(from) > LONG {
            return Ok(None);
        }
        self.turn()
    }

    fn is_large(&self, file: &FileInfo, from: u64, end: Option<u64>) -> bool {
        let size = if compressed(&file.name) {
            file.size.saturating_mul(8)
        } else {
            file.size
        };
        !matches!(self.source.location, Location::Server(_))
            && end.unwrap_or(size).saturating_sub(from) >= LARGE
    }

    fn read_together(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        number: u32,
        from: u64,
        end: Option<u64>,
    ) -> Result<(u64, Option<LineId>), Problem> {
        let mut last = None;
        if state.assembler.is_undecided() || !self.is_large(file, from, end) {
            return Ok((from, last));
        }
        let mut until = end.unwrap_or(u64::MAX);
        if state.assembler.counts_days() {
            until = until.min(state.assembler.days_until(number).unwrap_or(0));
        }
        self.flush(state);
        let origin = self.indexable(reader, &state.assembler, file, number)?;
        let mut blocks =
            origin.map(|origin| (origin, Cutter::new(state.assembler.parent(), BLOCK_LINES)));
        let assembler = &mut state.assembler;
        let indexed = blocks.is_some();
        let long = end.unwrap_or(file.size).saturating_sub(from) > LONG;
        let reached = windows(reader, file, from, until, |offset, bytes| {
            self.control.check()?;
            let _turn = if long { self.turn()? } else { None };
            let found = pieces(bytes, |line| {
                assembler.begins_a_record(file, &String::from_utf8_lossy(line))
            });
            let work: Vec<_> = found
                .into_iter()
                .enumerate()
                .map(|(ix, piece)| {
                    let part = if ix == 0 {
                        assembler.split_off()
                    } else {
                        assembler.fork()
                    };
                    (piece, part)
                })
                .collect();
            let mut done: Vec<_> = work
                .into_par_iter()
                .map(|(piece, mut part)| {
                    let mut lines = Vec::new();
                    let mut splitter = Splitter::at(offset + piece.start as u64);
                    splitter.push(&bytes[piece], |offset, text| {
                        part.push(file, number, offset, &text, &mut lines);
                    });
                    let first = lines.first().map(|line| line.id.at);
                    let last = lines.last().map(|line| line.id);
                    let packed = if indexed {
                        Packed::default()
                    } else {
                        Packed::from(std::mem::take(&mut lines))
                    };
                    (part, packed, lines, first, last)
                })
                .collect();
            for ix in 1..done.len() {
                let Some(at) = done[ix].3 else {
                    continue;
                };
                let (part, packed, lines, ..) = &mut done[ix - 1];
                if part.has_orphans() {
                    let mut orphans = Vec::new();
                    part.release(at, &mut orphans);
                    if indexed {
                        lines.append(&mut orphans);
                        lines.sort_by_key(|line| line.id.offset);
                    } else {
                        packed.append(orphans.into());
                    }
                }
            }
            for (part, packed, lines, _, found) in done {
                assembler.rejoin(part);
                match &mut blocks {
                    Some((origin, cutter)) => {
                        cutter.push(lines);
                        while let Some(block) = cutter.cut() {
                            self.send_lines(self.block(origin, block));
                        }
                    }
                    None => self.send_lines(packed),
                }
                last = found.or(last);
            }
            self.send(FromReader::Format {
                name: assembler.format_name().map(str::to_string),
                misfits: assembler.misfits(),
            });
            Ok(())
        })?;
        if let Some((origin, cutter)) = &mut blocks
            && let Some(block) = cutter.last(reached)
        {
            self.send_lines(self.block(origin, block));
        }
        state.indexed |= indexed && reached > from;
        Ok((reached, last))
    }

    fn indexable(
        &self,
        reader: &mut dyn Reader,
        assembler: &Assembler,
        file: &FileInfo,
        number: u32,
    ) -> Result<Option<Arc<Origin>>, Problem> {
        if self.source.load != Load::Everything || compressed(&file.name) {
            return Ok(None);
        }
        Ok(reader.hold(file)?.map(|bytes| {
            Arc::new(Origin {
                bytes,
                server: None,
                info: file.clone(),
                number,
                assembler: assembler.fork(),
            })
        }))
    }

    fn block(&self, origin: &Arc<Origin>, (at, lines): (BlockAt, Vec<Arc<Line>>)) -> Packed {
        let block = Block {
            origin: origin.clone(),
            source: self.source.id,
            at,
            piece: 0,
        };
        Packed::indexed(Arc::new(block), Arc::new(lines))
    }

    fn read_served(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        number: u32,
    ) -> Result<Option<u64>, Problem> {
        if self.source.location == Location::ThisComputer
            || self.source.load != Load::Everything
            || compressed(&file.name)
            || file.size < INDEX_OVER
            || state.assembler.counts_days()
        {
            return Ok(None);
        }
        let Some(format) = state.assembler.preferred() else {
            return Ok(None);
        };
        let request = IndexRequest {
            format: format.to_string(),
            pattern: self.pattern.clone(),
            zone: self.zone,
            roles: self.roles.clone(),
        };
        let (modified, index) = match reader.index(file, &request)? {
            Offer::No => return Ok(None),
            Offer::Busy(problem) => {
                self.send(FromReader::Problem(problem));
                return Ok(None);
            }
            Offer::Index { modified, index } => (modified, index),
        };
        self.flush(state);
        let info = FileInfo {
            modified,
            ..file.clone()
        };
        let origin = Arc::new(Origin {
            bytes: index.clone(),
            server: Some(index.clone()),
            info,
            number,
            assembler: state.assembler.fork(),
        });
        let mut taken = 0;
        let mut parent = None;
        let mut last = None;
        let mut held = Vec::new();
        let mut shown = Instant::now();
        while let Some(pieces) = index.pieces()? {
            self.control.check()?;
            if let Some(piece) = pieces.last() {
                let (at, offset) = piece.last;
                last = Some(LineId {
                    at,
                    source: self.source.id,
                    file: number,
                    offset,
                });
                parent = piece.after.clone();
            }
            let first = taken;
            taken += pieces.len();
            held.extend((first..).zip(pieces));
            if shown.elapsed() >= SHOWN_EVERY {
                self.send(FromReader::Served {
                    origin: origin.clone(),
                    pieces: std::mem::take(&mut held),
                });
                shown = Instant::now();
            }
        }
        if !held.is_empty() {
            self.send(FromReader::Served {
                origin,
                pieces: held,
            });
        }
        state.assembler.resume(parent);
        state.current.last = last.or(state.current.last);
        state.indexed = true;
        Ok(Some(index.end()))
    }

    fn read_current(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        let from = state.current.splitter.position();
        let _turn = self.turn_for_all(&state.current.info, from, None)?;
        if state.current.info.identity.is_some() && !state.current.splitter.pending() {
            let file = state.current.info.clone();
            let number = state.current.number;
            let (reached, last) = self.read_together(reader, state, &file, number, from, None)?;
            if reached > from {
                state.current.splitter = Splitter::at(reached);
                state.current.last = last.or(state.current.last);
                state.current.grew_at = Instant::now();
            }
        }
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
            self.arrived(-1);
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
        if self.every() {
            return self.follow_added(reader, state);
        }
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

    fn follow_added(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        if state
            .every
            .checked
            .is_some_and(|checked| checked.elapsed() < ADDED_EVERY)
        {
            return Ok(());
        }
        state.every.checked = Some(Instant::now());
        let mut files = reader.files()?;
        files.retain(|file| state.every.seen.get(&file.path) != Some(file));
        if files.is_empty() {
            return Ok(());
        }
        for file in every_file(files).files {
            self.control.check()?;
            let before = state.every.seen.get(&file.path).cloned();
            match self.take_in(reader, state, &file, before) {
                Ok(()) => {}
                Err(problem) if problem.kind.can_retry() || self.control.cancelled() => {
                    return Err(problem);
                }
                Err(problem) => self.send(FromReader::Problem(problem)),
            }
            state.every.seen.insert(file.path.clone(), file);
        }
        self.flush(state);
        Ok(())
    }

    fn take_in(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        before: Option<FileInfo>,
    ) -> Result<(), Problem> {
        if state.assembler.is_undecided() && state.current.last.is_none() && file.size > 0 {
            let alone = every_file(vec![file.clone()]);
            state.assembler = self.assembler(self.pick_format(reader, &alone)?);
        }
        if let Some(before) = before {
            if compressed(&file.name) {
                if before.size == file.size {
                    return Ok(());
                }
            } else if self.read_on(reader, state, file, &before)? {
                return Ok(());
            }
        }
        let next = self.another(state, file, 0);
        self.switch_to(state, next);
        state.assembler.forget_parent();
        self.read_current(reader, state)?;
        if compressed(&file.name) {
            self.finish_current(state);
        }
        Ok(())
    }

    fn read_on(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        before: &FileInfo,
    ) -> Result<bool, Problem> {
        if state.current.info.path != file.path {
            let tracked = match state.every.read.remove(&file.path) {
                Some(tracked) => tracked,
                None => {
                    let older = state.older.iter_mut().find(|o| o.info.path == file.path);
                    match older {
                        Some(older) => {
                            older.end.get_or_insert(before.size);
                            Tracked {
                                number: older.number,
                                info: before.clone(),
                                head: Vec::new(),
                                splitter: Splitter::at(before.size),
                                last: None,
                                tail: None,
                                grew_at: Instant::now(),
                            }
                        }
                        None => self.another(state, file, before.size),
                    }
                }
            };
            self.switch_to(state, tracked);
            state.assembler.forget_parent();
        }
        let current = &state.current;
        if file.size < current.splitter.position()
            || (!current.head.is_empty() && !head(reader, file)?.starts_with(&current.head))
        {
            return Ok(false);
        }
        state.current.info = file.clone();
        if file.size > state.current.splitter.position() {
            self.read_current(reader, state)?;
        }
        Ok(true)
    }

    fn another(&self, state: &mut State, file: &FileInfo, from: u64) -> Tracked {
        state.every.newest += 1;
        self.send(FromReader::File {
            number: state.every.newest,
            name: file.name.clone(),
        });
        Tracked {
            number: state.every.newest,
            info: file.clone(),
            head: Vec::new(),
            splitter: Splitter::at(from),
            last: None,
            tail: None,
            grew_at: Instant::now(),
        }
    }

    fn switch_to(&self, state: &mut State, next: Tracked) {
        self.show_tail(state);
        let mut before = std::mem::replace(&mut state.current, next);
        state.current.last = state.current.last.or(before.last);
        if before.info.path != state.current.info.path && !compressed(&before.info.name) {
            before.last = None;
            state.every.read.insert(before.info.path.clone(), before);
        }
    }

    fn remember(
        &self,
        reader: &mut dyn Reader,
        state: &mut State,
        file: &FileInfo,
        number: u32,
        splitter: Splitter,
    ) -> Result<(), Problem> {
        if !self.every()
            || compressed(&file.name)
            || file.path == state.current.info.path
            || state.every.read.contains_key(&file.path)
        {
            return Ok(());
        }
        let tracked = Tracked {
            number,
            head: head(reader, file)?,
            info: file.clone(),
            splitter,
            last: None,
            tail: None,
            grew_at: Instant::now(),
        };
        state.every.read.insert(file.path.clone(), tracked);
        Ok(())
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
        if state.indexed && (identity.is_none() || newest.identity == identity) {
            state.reload = true;
            return Ok(());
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
        let following = state.assembler.parent();
        let read = self.read_older(reader, state);
        state.assembler.resume(following);
        read?;
        self.flush(state);
        self.send(FromReader::Earlier {
            more: !state.older.is_empty(),
        });
        Ok(())
    }

    fn read_older(&self, reader: &mut dyn Reader, state: &mut State) -> Result<(), Problem> {
        let files = reader.files()?;
        let mut wanted = EARLIER;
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
                    let start =
                        start_of_entry(reader, &whole, start, &state.assembler, &self.control)?;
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
            state.assembler.forget_parent();
            if start == 0 && !self.every() {
                let rotations = state.rotations;
                self.join_to_earlier(
                    reader,
                    &mut state.assembler,
                    (&file, start),
                    &state.older,
                    |older| self.find_older(&files, older, rotations),
                )
                .inspect_err(|_| state.older.push(older.clone()))?;
            }
            let read = self.read_range(reader, state, &file, number, &mut splitter, end);
            if let Err(problem) = read {
                state.older.push(older);
                return Err(problem);
            }
            self.remember(reader, state, &file, number, splitter)?;
            if start > 0 {
                older.end = Some(start);
                state.older.push(older);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use pulse_core::{DAY, Parsed, Servers, SourceId, leading_clock};

    use super::*;
    use crate::{
        store::{Cursor, Store},
        testing::{TestClouds, TestFiles, TestFormat, TestServers},
    };

    struct ClockOnly;

    impl Format for ClockOnly {
        fn name(&self) -> &str {
            "Clock"
        }

        fn parse(&self, line: &str, _: &FileInfo) -> Option<Parsed> {
            let clock = leading_clock(line)?;
            Some(Parsed {
                at: Some(100 * DAY + clock),
                fields: Vec::new(),
            })
        }
    }

    struct Loaded {
        lines: Vec<Arc<Line>>,
        told: Option<(Option<String>, usize)>,
        batches: usize,
    }

    fn loaded(format: Arc<dyn Format>, text: &str, location: Location) -> Loaded {
        let files = TestFiles::default();
        files.append("/l/big.log", text);
        let (events, received) = mpsc::channel();
        let servers: Arc<dyn Servers> = Arc::new(TestServers::default());
        let job = Job {
            epoch: 1,
            in_flight: Arc::new(AtomicUsize::new(0)),
            turns: Arc::default(),
            source: Source {
                id: SourceId(1),
                project: pulse_core::UNMAPPED,
                location,
                folder: "/l".into(),
                name: "big.log".into(),
                format: None,
                filters: Vec::new(),
                load: Load::Everything,
                follow: false,
                read_as: None,
                connected: None,
            },
            formats: vec![format],
            pattern: String::new(),
            zone: pulse_core::Clock::UTC.offset,
            roles: HashMap::new(),
            connections: Arc::new(Connections::new(
                Arc::new(files.clone()),
                servers,
                Arc::new(TestClouds::default()),
                events.clone(),
            )),
            control: Arc::default(),
            events,
        };
        let listed = files.list("/l").unwrap();
        let set = job.listing(listed).unwrap();
        let mut reader = files.reader(&set).unwrap();
        job.load(reader.as_mut(), &set).unwrap();
        drop(job);
        let mut store = Store::default();
        let (mut told, mut batches) = (None, 0);
        while let Ok(event) = received.try_recv() {
            let Event::Reader { message, .. } = event else {
                continue;
            };
            match message {
                FromReader::Lines(lines) => {
                    batches += 1;
                    store.add(lines).unwrap();
                }
                FromReader::Format { name, misfits } => told = Some((name, misfits)),
                _ => {}
            }
        }
        let mut cursor = Cursor::default();
        let lines = (0..store.len())
            .map(|at| store.line(at, &mut cursor))
            .collect();
        Loaded {
            lines,
            told,
            batches,
        }
    }

    fn same_either_way(format: Arc<dyn Format>, text: &str) -> Vec<Arc<Line>> {
        let together = loaded(format.clone(), text, Location::ThisComputer);
        let alone = loaded(format, text, Location::Server("elsewhere".into()));
        assert_ne!(together.batches, alone.batches);
        assert_eq!(together.told, alone.told);
        assert_eq!(together.lines.len(), alone.lines.len());
        for (one, other) in together.lines.iter().zip(&alone.lines) {
            assert_eq!(one, other);
        }
        together.lines
    }

    #[test]
    fn a_large_file_read_in_parts_gives_the_same_lines() {
        let mut text = "no time yet\n".repeat(900);
        for n in 0..6_000 {
            let level = ["INFO", "WARN", "ERROR"][n % 3];
            text.push_str(&format!("{n} {level} request {n} done ms={}\n", n % 97));
            for frame in 0..n % 4 {
                text.push_str(&format!("    at frame {frame} of {n}\n"));
            }
            if n % 50 == 0 {
                text.push_str("loose words\r\n\n");
            }
        }
        text.push_str("6000 INFO no newline at the end");
        let lines = same_either_way(Arc::new(TestFormat), &text);
        assert_eq!(lines.len(), text.lines().count() - 1);
    }

    #[test]
    fn days_are_counted_the_same_way_in_parts() {
        let mut text = String::new();
        for n in 0..9_000u64 {
            let at = n * 97 % 86_400;
            text.push_str(&format!(
                "{:02}:{:02}:{:02} line {n}\n",
                at / 3600,
                at / 60 % 60,
                at % 60
            ));
        }
        let lines = same_either_way(Arc::new(ClockOnly), &text);
        let days = (lines[lines.len() - 1].id.at - lines[0].id.at) / DAY;
        assert!(days >= 9, "{days}");
    }

    #[test]
    fn retries_double_up_to_a_minute() {
        let delays: Vec<u64> = std::iter::successors(Some(1), |d| Some(longer(*d)))
            .take(8)
            .collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
    }

    #[test]
    fn a_chunk_starts_where_its_first_entry_begins() {
        let begins = |text: &str, at: usize| {
            let files = TestFiles::default();
            files.append("/l/a.log", text);
            let file = pulse_core::Place::list(&files, "/l").unwrap().remove(0);
            let set = FileSet {
                name: "a.log".into(),
                format: None,
                covers: None,
                files: vec![file.clone()],
            };
            let mut reader = pulse_core::Place::reader(&files, &set).unwrap();
            let formats = Formats::new(Some(Arc::new(TestFormat)), Vec::new());
            let assembler = Assembler::new(SourceId(1), formats, HashMap::new());
            let control = Control::default();
            start_of_entry(&mut *reader, &file, at as u64, &assembler, &control).unwrap()
        };
        let first = "1 DEBUG first\n";
        let short = format!("{first}2 DEBUG step\n  one\n  two\n3 DEBUG next\n");
        let next = short.find("3 DEBUG").unwrap();
        assert_eq!(
            begins(&short, short.find("  two").unwrap()),
            first.len() as u64
        );
        assert_eq!(begins(&short, next), next as u64);
        assert_eq!(begins(&short, 0), 0);
        let long = format!("{first}2 DEBUG step\n{}", "  more\n".repeat(50_000));
        assert_eq!(begins(&long, long.len() - 7), first.len() as u64);
        let longer = format!("{first}{}", "  more\n".repeat(400_000));
        let near_end = longer.len() - 7;
        assert_eq!(begins(&longer, near_end), near_end as u64);
        let untimed = "plain words\n".repeat(10);
        assert_eq!(begins(&untimed, 60), 60);
    }
}
