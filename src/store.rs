use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io,
    os::unix::fs::FileExt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use pulse_core::{
    Asked, ERROR_SEVERITY, Fields, FieldsBuilder, FileId, LevelSet, Line, LineId, Matcher,
    Matching, Millis, Piece, Problem, ProblemKind, Severity, SourceId, Term, judge_lines,
};
use rayon::prelude::*;

use crate::{
    blocks::{Block, BlockLines, Cache, FIRST_LOOK, KEPT},
    disk::{self, Fixed, Recent, scratch},
};

const CHUNK: usize = 64 * 1024;
const WINDOWS: usize = 48;
const SAME: u32 = u32::MAX;
const IN_RAW: u32 = 1 << 31;
const CHUNK_LINES: usize = 4_096;
const IN_BLOCK: u64 = 1 << 63;
const NOWHERE: u32 = u32::MAX;
const SLICE: usize = 128;
const FETCHED_KEPT: usize = 8_192;
const LISTED: u16 = ERROR_SEVERITY - 10;
const REBUILT: usize = 2;
const SPARE: u64 = if cfg!(test) {
    64 * 1024
} else {
    64 * 1024 * 1024
};
pub(crate) const GONE: &str = "This line is no longer in the file.";

fn in_block(block: u32, index: u32) -> u64 {
    IN_BLOCK | (u64::from(block) << 32) | u64::from(index)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Entry {
    pub id: LineId,
    at: u64,
    length: u32,
    severity: u16,
    fits: bool,
}

impl Default for Entry {
    fn default() -> Self {
        Self {
            id: LineId {
                at: 0,
                source: SourceId(0),
                file: 0,
                offset: 0,
            },
            at: 0,
            length: 0,
            severity: 0,
            fits: true,
        }
    }
}

impl Fixed for Entry {
    const SIZE: usize = 39;

    fn put(self, into: &mut Vec<u8>) {
        into.extend_from_slice(&self.id.at.to_le_bytes());
        into.extend_from_slice(&self.id.source.0.to_le_bytes());
        into.extend_from_slice(&self.id.file.to_le_bytes());
        into.extend_from_slice(&self.id.offset.to_le_bytes());
        into.extend_from_slice(&self.at.to_le_bytes());
        into.extend_from_slice(&self.length.to_le_bytes());
        into.extend_from_slice(&self.severity.to_le_bytes());
        into.push(u8::from(self.fits));
    }

    fn take(mut from: &[u8]) -> Self {
        fn next<const N: usize>(from: &mut &[u8]) -> [u8; N] {
            let Some((first, rest)) = from.split_first_chunk() else {
                return [0; N];
            };
            *from = rest;
            *first
        }
        let from = &mut from;
        Self {
            id: LineId {
                at: i64::from_le_bytes(next(from)),
                source: SourceId(u32::from_le_bytes(next(from))),
                file: u32::from_le_bytes(next(from)),
                offset: u64::from_le_bytes(next(from)),
            },
            at: u64::from_le_bytes(next(from)),
            length: u32::from_le_bytes(next(from)),
            severity: u16::from_le_bytes(next(from)),
            fits: next::<1>(from) != [0],
        }
    }
}

impl Entry {
    pub fn severity(self) -> usize {
        usize::from(self.severity)
    }

    pub fn block(self) -> Option<(u32, u32)> {
        (self.at & IN_BLOCK != 0).then_some((((self.at & !IN_BLOCK) >> 32) as u32, self.at as u32))
    }
}

#[derive(Default)]
pub(crate) struct Cursor {
    held: Vec<(u64, Vec<u8>)>,
    chunk: Option<(usize, Arc<Vec<Entry>>)>,
    block: Option<(u32, BlockLines)>,
}

impl Cursor {
    fn get(&mut self, file: &File, at: u64, length: usize) -> &[u8] {
        let end = at + length as u64;
        let found = self
            .held
            .iter()
            .position(|(start, bytes)| at >= *start && end <= start + bytes.len() as u64);
        match found {
            Some(found) => self.held[..=found].rotate_right(1),
            None => {
                let mut bytes = match self.held.len() {
                    WINDOWS.. => self.held.pop().map(|held| held.1).unwrap_or_default(),
                    _ => Vec::new(),
                };
                bytes.resize(length.max(CHUNK), 0);
                let mut read = 0;
                while read < bytes.len() {
                    match file.read_at(&mut bytes[read..], at + read as u64) {
                        Ok(0) | Err(_) => break,
                        Ok(more) => read += more,
                    }
                }
                bytes.truncate(read);
                self.held.insert(0, (at, bytes));
            }
        }
        self.held
            .first()
            .and_then(|(start, bytes)| {
                let from = (at - start) as usize;
                bytes.get(from..from + length)
            })
            .unwrap_or_default()
    }
}

#[derive(Default)]
pub(crate) struct Record<'a> {
    pub message: &'a str,
    pub raw: &'a str,
    pub fields: Vec<(&'a str, &'a str)>,
}

fn number(bytes: &mut &[u8]) -> Option<u32> {
    let (first, rest) = bytes.split_first_chunk::<4>()?;
    *bytes = rest;
    Some(u32::from_le_bytes(*first))
}

fn text<'a>(bytes: &mut &'a [u8], length: u32) -> Option<&'a str> {
    let (first, rest) = bytes.split_at_checked(length as usize)?;
    *bytes = rest;
    std::str::from_utf8(first).ok()
}

fn sized<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    let length = number(bytes)?;
    text(bytes, length)
}

fn value<'a>(bytes: &mut &'a [u8], length: u32, raw: &'a str) -> Option<&'a str> {
    if length & IN_RAW == 0 {
        return text(bytes, length);
    }
    let at = number(bytes)? as usize;
    raw.get(at..at + (length & !IN_RAW) as usize)
}

fn decode(mut bytes: &[u8]) -> Option<Record<'_>> {
    let bytes = &mut bytes;
    let raw = sized(bytes)?;
    let length = number(bytes)?;
    let message = if length == SAME {
        raw
    } else {
        value(bytes, length, raw)?
    };
    let count = number(bytes)?;
    let mut fields = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let name = sized(bytes)?;
        let length = number(bytes)?;
        fields.push((name, value(bytes, length, raw)?));
    }
    Some(Record {
        message,
        raw,
        fields,
    })
}

fn put(into: &mut Vec<u8>, text: &str) {
    into.extend_from_slice(&(text.len() as u32).to_le_bytes());
    into.extend_from_slice(text.as_bytes());
}

fn put_value(into: &mut Vec<u8>, raw: &str, value: &str, at: Option<usize>) {
    match at.filter(|at| raw.get(*at..at + value.len()) == Some(value)) {
        Some(at) => {
            into.extend_from_slice(&(value.len() as u32 | IN_RAW).to_le_bytes());
            into.extend_from_slice(&(at as u32).to_le_bytes());
        }
        None => put(into, value),
    }
}

fn encode(into: &mut Vec<u8>, line: &Line) {
    put(into, &line.raw);
    if line.message == line.raw {
        into.extend_from_slice(&SAME.to_le_bytes());
    } else {
        let at = line.raw.find(&*line.message);
        put_value(into, &line.raw, &line.message, at);
    }
    into.extend_from_slice(&(line.fields.len() as u32).to_le_bytes());
    for (name, value, at) in line.fields.placed() {
        put(into, name);
        put_value(into, &line.raw, value, at);
    }
}

fn no_room(error: &io::Error) -> Problem {
    Problem::new(
        ProblemKind::DiskFull,
        format!("New lines can’t be kept: {error}."),
        "Free some space in the temporary folder, then open the source again.",
    )
}

#[derive(Default)]
pub(crate) struct Packed {
    bytes: Vec<u8>,
    entries: Vec<Entry>,
    severities: Vec<Severity>,
    names: Vec<Arc<str>>,
    blocks: Vec<(Arc<Block>, Option<BlockLines>)>,
    weight: usize,
}

fn place(severities: &mut Vec<Severity>, severity: &Severity) -> u16 {
    let found = severities.iter().position(|held| held == severity);
    let at = found.unwrap_or_else(|| {
        severities.push(severity.clone());
        severities.len() - 1
    });
    u16::try_from(at + 1).unwrap_or(0)
}

impl Packed {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn size(&self) -> usize {
        self.bytes.len() + self.weight
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn indexed(block: Arc<Block>, lines: BlockLines) -> Self {
        let mut packed = Self {
            weight: block.len() as usize,
            ..Self::default()
        };
        packed.entries.reserve(lines.len());
        for (index, line) in lines.iter().enumerate() {
            let severity = match &line.severity {
                Some(severity) => place(&mut packed.severities, severity),
                None => 0,
            };
            for (name, _) in &line.fields {
                packed.note(name);
            }
            packed.entries.push(Entry {
                id: line.id,
                at: in_block(0, index as u32),
                length: 0,
                severity,
                fits: line.fits,
            });
        }
        packed.blocks.push((block, Some(lines)));
        packed
    }

    pub fn first(&self) -> Option<LineId> {
        self.entries.iter().map(|entry| entry.id).min()
    }

    pub fn names(&self) -> &[Arc<str>] {
        &self.names
    }

    fn note(&mut self, name: &Arc<str>) {
        if !self.names.contains(name) {
            self.names.push(name.clone());
        }
    }

    fn push(&mut self, line: &Line) {
        let start = self.bytes.len();
        encode(&mut self.bytes, line);
        let severity = match &line.severity {
            Some(severity) => place(&mut self.severities, severity),
            None => 0,
        };
        for (name, _) in &line.fields {
            self.note(name);
        }
        self.entries.push(Entry {
            id: line.id,
            at: start as u64,
            length: (self.bytes.len() - start) as u32,
            severity,
            fits: line.fits,
        });
    }

    pub fn append(&mut self, other: Packed) {
        if self.is_empty() {
            *self = other;
            return;
        }
        let base = self.bytes.len() as u64;
        let blocks = self.blocks.len() as u32;
        let numbers: Vec<u16> = other
            .severities
            .iter()
            .map(|severity| place(&mut self.severities, severity))
            .collect();
        self.bytes.extend_from_slice(&other.bytes);
        self.entries
            .extend(other.entries.into_iter().map(|mut entry| {
                entry.at = match entry.block() {
                    Some((block, index)) => in_block(block + blocks, index),
                    None => entry.at + base,
                };
                entry.severity = entry.severity().checked_sub(1).map_or(0, |at| numbers[at]);
                entry
            }));
        for name in &other.names {
            self.note(name);
        }
        self.blocks.extend(other.blocks);
        let older = self.blocks.len().saturating_sub(KEPT);
        for (_, lines) in self.blocks.iter_mut().take(older) {
            *lines = None;
        }
        self.weight += other.weight;
    }

    pub fn retain(&mut self, keep: impl Fn(LineId) -> bool) {
        self.entries.retain(|entry| keep(entry.id));
    }
}

impl From<Vec<Arc<Line>>> for Packed {
    fn from(lines: Vec<Arc<Line>>) -> Self {
        let mut packed = Self::default();
        packed.entries.reserve(lines.len());
        for line in &lines {
            packed.push(line);
        }
        packed
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Held {
    pub file: FileId,
    pub severity: usize,
    pub lines: usize,
    pub first: Millis,
    pub last: Millis,
}

impl From<Entry> for Held {
    fn from(entry: Entry) -> Self {
        Self {
            file: entry.id.file_id(),
            severity: entry.severity(),
            lines: 1,
            first: entry.id.at,
            last: entry.id.at,
        }
    }
}

fn tallied(entries: &[Entry]) -> Arc<[Held]> {
    let mut tallies: Vec<Held> = Vec::new();
    for entry in entries {
        let one = Held::from(*entry);
        match tallies
            .iter_mut()
            .find(|held| held.file == one.file && held.severity == one.severity)
        {
            Some(held) => {
                held.lines += 1;
                held.first = held.first.min(one.first);
                held.last = held.last.max(one.last);
            }
            None => tallies.push(one),
        }
    }
    tallies.into()
}

#[derive(Debug)]
pub(crate) struct Part {
    block: u32,
    first: LineId,
    last: LineId,
    count: usize,
    from: u32,
}

fn rebuildable(entries: &[Entry], parts: &[Part]) -> bool {
    if entries
        .iter()
        .any(|entry| entry.block().is_some_and(|(_, index)| index == NOWHERE))
    {
        return true;
    }
    if parts.len() > REBUILT {
        return false;
    }
    let mut wanted = parts.iter().flat_map(|part| {
        (0..part.count as u32).map(|line| (part.block, part.from.wrapping_add(line)))
    });
    entries.iter().all(|entry| entry.block() == wanted.next())
}

pub(crate) enum Span<'a> {
    Straight {
        start: usize,
        count: usize,
        parts: &'a [Part],
    },
    Written {
        start: usize,
        entries: Arc<Vec<Entry>>,
    },
}

impl Span<'_> {
    pub fn start(&self) -> usize {
        match self {
            Self::Straight { start, .. } | Self::Written { start, .. } => *start,
        }
    }

    pub fn end(&self) -> usize {
        match self {
            Self::Straight { start, count, .. } => start + count,
            Self::Written { start, entries } => start + entries.len(),
        }
    }

    pub fn blocks(&self, reads: bool, hidden: &HashSet<FileId>) -> Vec<u32> {
        match self {
            Self::Straight { parts, .. } => parts
                .iter()
                .filter(|part| !hidden.contains(&part.first.file_id()))
                .map(|part| part.block)
                .collect(),
            Self::Written { entries, .. } if reads => {
                let mut blocks: Vec<u32> = Vec::new();
                for entry in entries.iter() {
                    if let Some((block, index)) = entry.block()
                        && index != NOWHERE
                        && blocks.last() != Some(&block)
                        && !hidden.contains(&entry.id.file_id())
                    {
                        blocks.push(block);
                    }
                }
                blocks
            }
            Self::Written { .. } => Vec::new(),
        }
    }

    pub fn marked(
        &self,
        marks: &HashMap<u32, Arc<Vec<u16>>>,
        hidden: &HashSet<FileId>,
    ) -> Option<Vec<u16>> {
        let Self::Straight { count, parts, .. } = self else {
            return None;
        };
        let mut found = Vec::with_capacity(*count);
        for part in parts.iter() {
            if hidden.contains(&part.first.file_id()) {
                found.resize(found.len() + part.count, 0);
                continue;
            }
            let from = part.from as usize;
            let lines = marks.get(&part.block)?;
            found.extend_from_slice(lines.get(from..from.checked_add(part.count)?)?);
        }
        Some(found)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Listed {
    pub position: u32,
    pub severity: u16,
    block: u32,
    at: Millis,
    offset: u64,
}

#[derive(Debug)]
struct Indexed {
    parts: Vec<Part>,
    listed: Vec<Listed>,
    slices: Vec<Held>,
}

#[derive(Clone, Debug)]
struct Sealed {
    first: LineId,
    end: LineId,
    last: Millis,
    start: usize,
    count: usize,
    at: u64,
    held: Arc<[Held]>,
    unfit: usize,
    indexed: Option<Arc<Indexed>>,
}

const QUERIES_KEPT: usize = 3;

type Fetched = HashMap<(u32, u64), Arc<Line>>;

fn found(lines: &[Arc<Line>], listed: &Listed) -> Option<Arc<Line>> {
    let id = (listed.at, listed.offset);
    let at = lines
        .binary_search_by_key(&id, |line| (line.id.at, line.id.offset))
        .ok()?;
    lines.get(at).cloned()
}

type Answered = (Asked, HashMap<u32, Arc<Vec<u16>>>);

#[derive(Default)]
struct Answers(Vec<Answered>);

impl Answers {
    fn get(&self, query: &Asked, number: u32) -> Option<Arc<Vec<u16>>> {
        let held = self.0.iter().find(|held| held.0 == *query)?;
        held.1.get(&number).cloned()
    }

    fn put(&mut self, query: &Asked, number: u32, marks: Arc<Vec<u16>>) {
        match self.0.iter_mut().find(|held| held.0 == *query) {
            Some(held) => {
                held.1.insert(number, marks);
            }
            None => {
                if self.0.len() >= QUERIES_KEPT {
                    self.0.remove(0);
                }
                self.0
                    .push((query.clone(), HashMap::from([(number, marks)])));
            }
        }
    }
}

pub(crate) struct Sketch<'a> {
    pub block: Option<u32>,
    pub count: usize,
    pub first: LineId,
    pub last: LineId,
    pub held: &'a [Held],
    pub listed: &'a [Listed],
    pub unfit: usize,
}

fn spread(held: Held, together: &impl Fn(Millis, Millis) -> bool, with: &mut impl FnMut(Held)) {
    if together(held.first, held.last) {
        with(held);
        return;
    }
    if held.lines <= 1 {
        with(Held {
            last: held.first,
            ..held
        });
        return;
    }
    let middle = held.first + (held.last - held.first) / 2;
    let early = held.lines / 2;
    spread(
        Held {
            lines: early,
            last: middle,
            ..held
        },
        together,
        with,
    );
    spread(
        Held {
            lines: held.lines - early,
            first: middle + 1,
            ..held
        },
        together,
        with,
    );
}

#[derive(Default)]
pub(crate) struct Store {
    sealed: Arc<Vec<Sealed>>,
    tail: Arc<Vec<Entry>>,
    severities: Arc<Vec<Severity>>,
    numbers: Arc<HashMap<Severity, u16>>,
    file: Option<Arc<File>>,
    end: u64,
    index: Option<Arc<File>>,
    index_end: u64,
    recent: Recent<Entry>,
    blocks: Arc<Vec<Option<Arc<Block>>>>,
    cache: Arc<Cache>,
    listed: Arc<Vec<u16>>,
    made: u64,
    fields: Arc<Mutex<Option<Fields>>>,
    answers: Arc<Mutex<Answers>>,
    fetched: Arc<Mutex<Fetched>>,
}

impl Clone for Store {
    fn clone(&self) -> Self {
        Self {
            sealed: self.sealed.clone(),
            tail: self.tail.clone(),
            severities: self.severities.clone(),
            numbers: self.numbers.clone(),
            file: self.file.clone(),
            end: self.end,
            index: self.index.clone(),
            index_end: self.index_end,
            recent: Recent::default(),
            blocks: self.blocks.clone(),
            cache: self.cache.clone(),
            listed: self.listed.clone(),
            made: self.made,
            fields: self.fields.clone(),
            answers: self.answers.clone(),
            fetched: self.fetched.clone(),
        }
    }
}

fn opened(file: &mut Option<Arc<File>>) -> Result<Arc<File>, Problem> {
    Ok(match file {
        Some(file) => file.clone(),
        None => {
            let made = Arc::new(scratch().map_err(|error| no_room(&error))?);
            file.insert(made).clone()
        }
    })
}

fn merge(old: &[Entry], new: &[Entry]) -> Vec<Entry> {
    let mut merged = Vec::with_capacity(old.len() + new.len());
    let mut old = old.iter().peekable();
    for entry in new {
        while let Some(earlier) = old.next_if(|held| held.id < entry.id) {
            merged.push(*earlier);
        }
        merged.push(*entry);
    }
    merged.extend(old);
    merged
}

impl Store {
    fn sealed_len(&self) -> usize {
        self.sealed
            .last()
            .map_or(0, |chunk| chunk.start + chunk.count)
    }

    pub fn len(&self) -> usize {
        self.sealed_len() + self.tail.len()
    }

    fn parsed(&self, block: u32) -> Option<BlockLines> {
        if let Some(lines) = self.cache.get(block) {
            return Some(lines);
        }
        let held = self.blocks.get(block as usize)?.as_ref()?;
        let lines = Arc::new(held.read()?);
        self.cache.put(block, lines.clone());
        Some(lines)
    }

    fn rebuild(&self, parts: &[Part]) -> Vec<Entry> {
        let mut entries = Vec::with_capacity(parts.iter().map(|part| part.count).sum());
        for part in parts {
            let before = entries.len();
            if let Some(lines) = self.parsed(part.block) {
                let start = lines.partition_point(|line| line.id < part.first);
                for (index, line) in lines.iter().enumerate().skip(start) {
                    if line.id > part.last {
                        break;
                    }
                    let severity = line.severity.as_ref();
                    entries.push(Entry {
                        id: line.id,
                        at: in_block(part.block, index as u32),
                        length: 0,
                        severity: severity.and_then(|s| self.numbers.get(s)).map_or(0, |n| *n),
                        fits: line.fits,
                    });
                }
            }
            if entries.len() - before != part.count {
                entries.truncate(before);
                entries.extend((0..part.count as u64).map(|line| Entry {
                    id: LineId {
                        offset: part.first.offset + line,
                        ..part.first
                    },
                    at: in_block(part.block, NOWHERE),
                    length: 0,
                    severity: 0,
                    fits: false,
                }));
            }
        }
        if parts.len() > 1 {
            entries.sort_by_key(|entry| entry.id);
        }
        entries
    }

    pub fn matching(
        &self,
        terms: &[Term],
        from: usize,
        stale: &dyn Fn() -> bool,
    ) -> Option<HashMap<u32, Matching>> {
        let mut wanted: Vec<u32> = self
            .sealed
            .iter()
            .filter(|chunk| chunk.start + chunk.count > from)
            .filter_map(|chunk| self.whole(chunk))
            .filter(|number| !self.is_served(*number))
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        if wanted.is_empty() {
            return None;
        }
        let names: Vec<&str> = terms.iter().map(|term| term.field.as_str()).collect();
        let mut held = self.fields.lock().unwrap_or_else(PoisonError::into_inner);
        if held.is_none() {
            *held = Fields::new().ok();
        }
        let fields = held.as_mut()?;
        for blocks in fields
            .missing(&wanted, &names)
            .chunks(rayon::current_num_threads())
        {
            if stale() {
                return None;
            }
            let read: Vec<(u32, BlockLines)> = blocks
                .par_iter()
                .filter_map(|number| {
                    let lines = match self.cache.get(*number) {
                        Some(lines) => lines,
                        None => Arc::new(self.block(*number)?.read()?),
                    };
                    Some((*number, lines))
                })
                .collect();
            if read.len() != blocks.len() {
                return None;
            }
            let severity = |line: &Line| {
                let severity = line.severity.as_ref();
                severity
                    .and_then(|severity| self.numbers.get(severity))
                    .map_or(0, |number| *number)
            };
            fields.add(&read, &names, severity).ok()?;
        }
        fields.matching(terms).ok()
    }

    pub fn is_straight(&self, at: usize) -> bool {
        at < self.sealed_len() && self.sealed[self.chunk_of(at)].at & IN_BLOCK != 0
    }

    pub fn span(&self, at: usize) -> Option<Span<'_>> {
        if at >= self.len() {
            return None;
        }
        let sealed = self.sealed_len();
        if at >= sealed {
            return Some(Span::Written {
                start: sealed,
                entries: self.tail.clone(),
            });
        }
        let chunk = &self.sealed[self.chunk_of(at)];
        Some(match &chunk.indexed {
            Some(indexed) if chunk.at & IN_BLOCK != 0 => Span::Straight {
                start: chunk.start,
                count: chunk.count,
                parts: &indexed.parts,
            },
            _ => Span::Written {
                start: chunk.start,
                entries: self.load(chunk),
            },
        })
    }

    pub fn entries_of(&self, span: &Span) -> Arc<Vec<Entry>> {
        match span {
            Span::Straight { parts, .. } => Arc::new(self.rebuild(parts)),
            Span::Written { entries, .. } => entries.clone(),
        }
    }

    pub fn block_marks(&self, number: u32, query: &Asked) -> Option<Arc<Vec<u16>>> {
        if let Some(marks) = self.answers().get(query, number) {
            return Some(marks);
        }
        let block = self.block(number)?;
        let lines = match self.cache.get(number) {
            Some(lines) => lines,
            None => Arc::new(block.read()?),
        };
        let matcher = Matcher::new(&query.filter, |name| {
            query.fields.iter().any(|field| field == name)
        });
        let marks = Arc::new(judge_lines(&matcher, &query.levels, &lines));
        self.answers().put(query, number, marks.clone());
        Some(marks)
    }

    fn whole(&self, chunk: &Sealed) -> Option<u32> {
        match chunk.indexed.as_ref()?.parts.as_slice() {
            [part] => self
                .block(part.block)
                .filter(|block| block.at.count == part.count && part.count == chunk.count)
                .map(|_| part.block),
            _ => None,
        }
    }

    pub fn sketch(&self, at: usize) -> Option<Sketch<'_>> {
        if at >= self.sealed_len() {
            return None;
        }
        let chunk = &self.sealed[self.chunk_of(at)];
        let indexed = chunk.indexed.as_ref()?;
        (chunk.start == at).then(|| Sketch {
            block: self.whole(chunk),
            count: chunk.count,
            first: chunk.first,
            last: chunk.end,
            held: &chunk.held,
            listed: &indexed.listed,
            unfit: chunk.unfit,
        })
    }

    fn read(&self, chunk: &Sealed) -> Vec<Entry> {
        if let Some(indexed) = &chunk.indexed
            && chunk.at & IN_BLOCK != 0
        {
            return self.rebuild(&indexed.parts);
        }
        match &self.index {
            Some(index) => disk::read(index, chunk.at, chunk.count),
            None => vec![Entry::default(); chunk.count],
        }
    }

    fn load(&self, chunk: &Sealed) -> Arc<Vec<Entry>> {
        self.recent.get(chunk.at, || self.read(chunk))
    }

    pub fn is_served(&self, number: u32) -> bool {
        self.block(number)
            .is_some_and(|block| block.origin.server.is_some())
    }

    fn served(&self, chunk: &Sealed) -> bool {
        chunk
            .indexed
            .as_ref()
            .is_some_and(|indexed| indexed.parts.iter().any(|part| self.is_served(part.block)))
    }

    pub fn answer(
        &self,
        number: u32,
        query: &Asked,
        stale: &dyn Fn() -> bool,
    ) -> Option<Arc<Vec<u16>>> {
        let block = self.block(number)?;
        let server = block.origin.server.as_ref()?;
        if let Some(marks) = self.answers().get(query, number) {
            return Some(marks);
        }
        let marks = server.marks(query, block.piece, stale)?;
        let numbers: HashMap<usize, u32> = (0..)
            .zip(self.blocks.iter())
            .filter_map(|(number, held)| {
                let held = held.as_ref()?;
                Arc::ptr_eq(&held.origin, &block.origin).then_some((held.piece, number))
            })
            .collect();
        let mut answers = self.answers();
        for (piece, marks) in marks {
            if let Some(number) = numbers.get(&piece) {
                answers.put(query, *number, Arc::new(marks));
            }
        }
        answers.get(query, number)
    }

    fn answers(&self) -> MutexGuard<'_, Answers> {
        self.answers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn add_served(
        &mut self,
        block: Arc<Block>,
        piece: &Piece,
    ) -> Result<Option<usize>, Problem> {
        let count = block.at.count;
        if count == 0 {
            return Ok(None);
        }
        let (source, file) = (block.source, block.origin.number);
        let id = |(at, offset)| LineId {
            at,
            source,
            file,
            offset,
        };
        let (first, last) = (id(piece.first), id(piece.last));
        if self.last().is_some_and(|held| held >= first) {
            let Some(lines) = block.read() else {
                return Err(Problem::new(
                    ProblemKind::Unreadable,
                    "Part of the log couldn’t be read from the server.",
                    "Open the source again.",
                ));
            };
            return self.add(Packed::indexed(block, Arc::new(lines)));
        }
        if !self.tail.is_empty() {
            let held = self.tail.to_vec();
            let pieces = self.seal(&held)?;
            let from = self.sealed.len();
            Arc::make_mut(&mut self.sealed).extend(pieces);
            self.renumber(from);
            self.tail = Arc::default();
        }
        let numbers: Vec<u16> = piece
            .severities
            .iter()
            .map(|severity| self.number(Some(severity)))
            .collect();
        let mapped = |severity: u16| {
            usize::from(severity)
                .checked_sub(1)
                .and_then(|at| numbers.get(at).copied())
                .unwrap_or(0)
        };
        let held: Vec<Held> = piece
            .held
            .iter()
            .map(|tally| Held {
                file: first.file_id(),
                severity: usize::from(mapped(tally.severity)),
                lines: tally.lines as usize,
                first: tally.first,
                last: tally.last,
            })
            .collect();
        let number = self.blocks.len() as u32;
        let listed = piece
            .listed
            .iter()
            .filter(|line| (line.position as usize) < count)
            .map(|line| Listed {
                position: line.position,
                severity: mapped(line.severity),
                block: number,
                at: line.at,
                offset: line.offset,
            })
            .collect();
        Arc::make_mut(&mut self.blocks).push(Some(block));
        self.made += 1;
        let from = self.sealed.len();
        Arc::make_mut(&mut self.sealed).push(Sealed {
            first,
            end: last,
            last: last.at,
            start: 0,
            count,
            at: IN_BLOCK | self.made,
            indexed: Some(Arc::new(Indexed {
                parts: vec![Part {
                    block: number,
                    first,
                    last,
                    count,
                    from: 0,
                }],
                listed,
                slices: held.clone(),
            })),
            held: held.into(),
            unfit: 0,
        });
        self.renumber(from);
        Ok(Some(self.sealed[from].start))
    }

    fn refill(&mut self) {
        while self.tail.len() < CHUNK_LINES {
            let Some(last) = self.sealed.last() else {
                break;
            };
            if self.served(last) {
                break;
            }
            let mut held = self.read(last);
            held.extend_from_slice(&self.tail);
            self.tail = Arc::new(held);
            Arc::make_mut(&mut self.sealed).pop();
        }
    }

    fn unfit(&self, entry: Entry) -> bool {
        !entry.fits
            && entry
                .block()
                .is_none_or(|(block, index)| index != NOWHERE && !self.is_served(block))
    }

    pub fn is_unfit(&self, at: usize, cursor: &mut Cursor) -> bool {
        if at < self.sealed_len() && self.sealed[self.chunk_of(at)].unfit == 0 {
            return false;
        }
        let entry = self.entry_with(at, cursor);
        self.unfit(entry)
    }

    fn chunk_of(&self, at: usize) -> usize {
        self.sealed.partition_point(|chunk| chunk.start <= at) - 1
    }

    pub fn entry(&self, at: usize) -> Entry {
        match at.checked_sub(self.sealed_len()) {
            Some(at) => self.tail[at],
            None => {
                let chunk = &self.sealed[self.chunk_of(at)];
                self.load(chunk)[at - chunk.start]
            }
        }
    }

    pub fn entry_with(&self, at: usize, cursor: &mut Cursor) -> Entry {
        if let Some(at) = at.checked_sub(self.sealed_len()) {
            return self.tail[at];
        }
        if let Some((start, held)) = &cursor.chunk
            && let Some(entry) = at.checked_sub(*start).and_then(|at| held.get(at))
        {
            return *entry;
        }
        let chunk = &self.sealed[self.chunk_of(at)];
        let held = self.load(chunk);
        let entry = held[at - chunk.start];
        cursor.chunk = Some((chunk.start, held));
        entry
    }

    #[cfg(test)]
    pub fn each(&self, mut with: impl FnMut(Entry)) {
        for chunk in self.sealed.iter() {
            self.read(chunk).into_iter().for_each(&mut with);
        }
        self.tail.iter().for_each(|entry| with(*entry));
    }

    pub fn tally(&self, together: impl Fn(Millis, Millis) -> bool, mut with: impl FnMut(Held)) {
        for chunk in self.sealed.iter() {
            if together(chunk.first.at, chunk.last) {
                chunk.held.iter().for_each(|held| with(*held));
            } else if let Some(indexed) = &chunk.indexed {
                for held in &indexed.slices {
                    spread(*held, &together, &mut with);
                }
            } else {
                let entries = self.read(chunk);
                entries.into_iter().for_each(|entry| with(entry.into()));
            }
        }
        self.tail.iter().for_each(|entry| with((*entry).into()));
    }

    pub fn id(&self, at: usize) -> LineId {
        if let Some(listed) = self.listed_at(at)
            && let Some(block) = self.block(listed.block)
        {
            return LineId {
                at: listed.at,
                source: block.source,
                file: block.origin.number,
                offset: listed.offset,
            };
        }
        self.entry(at).id
    }

    fn block(&self, number: u32) -> Option<&Arc<Block>> {
        self.blocks.get(number as usize)?.as_ref()
    }

    fn listed_at(&self, at: usize) -> Option<&Listed> {
        if at >= self.sealed_len() {
            return None;
        }
        let chunk = &self.sealed[self.chunk_of(at)];
        let listed = &chunk.indexed.as_ref()?.listed;
        let within = (at - chunk.start) as u32;
        let found = listed.binary_search_by_key(&within, |l| l.position).ok()?;
        listed.get(found)
    }

    fn listed_line(&self, at: usize) -> Option<Arc<Line>> {
        let listed = self.listed_at(at)?;
        let held = self.block(listed.block)?;
        if let Some(lines) = self.cache.get(listed.block) {
            return found(&lines, listed);
        }
        if let Some(line) = self.fetched().get(&(listed.block, listed.offset)) {
            return Some(line.clone());
        }
        held.line(listed.at, listed.offset, self.listed_severity(listed))
    }

    fn listed_severity(&self, listed: &Listed) -> Option<Severity> {
        usize::from(listed.severity)
            .checked_sub(1)
            .and_then(|number| self.severities.get(number))
            .cloned()
    }

    fn fetched(&self) -> MutexGuard<'_, Fetched> {
        self.fetched.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn prepare(&self, positions: impl IntoIterator<Item = usize>) {
        let mut whole = HashSet::new();
        let mut alone = Vec::new();
        for at in positions {
            if at >= self.sealed_len() {
                continue;
            }
            let chunk = &self.sealed[self.chunk_of(at)];
            if !self.served(chunk) {
                continue;
            }
            match self.listed_at(at) {
                Some(listed) => alone.push(*listed),
                None => {
                    if let Some(indexed) = &chunk.indexed {
                        whole.extend(indexed.parts.iter().map(|part| part.block));
                    }
                }
            }
        }
        let mut wanted: HashMap<u32, Vec<Listed>> = HashMap::new();
        {
            let fetched = self.fetched();
            for listed in alone {
                if !fetched.contains_key(&(listed.block, listed.offset)) {
                    wanted.entry(listed.block).or_default().push(listed);
                }
            }
        }
        let mut ready = Vec::new();
        let mut sparse: Vec<(&Arc<Block>, Vec<Listed>)> = Vec::new();
        for (number, listed) in wanted {
            let Some(block) = self.block(number) else {
                continue;
            };
            let dense = listed.len() as u64 * FIRST_LOOK > block.len();
            if dense || whole.contains(&number) || self.cache.get(number).is_some() {
                if let Some(lines) = self.parsed(number) {
                    ready.extend(listed.iter().filter_map(|listed| {
                        Some(((number, listed.offset), found(&lines, listed)?))
                    }));
                }
            } else {
                sparse.push((block, listed));
            }
        }
        while let Some(origin) = sparse.first().map(|(block, _)| block.origin.clone()) {
            let (same, others): (Vec<_>, Vec<_>) = sparse
                .into_iter()
                .partition(|(block, _)| Arc::ptr_eq(&block.origin, &origin));
            sparse = others;
            let lines: Vec<(&Arc<Block>, Listed)> = same
                .into_iter()
                .flat_map(|(block, listed)| listed.into_iter().map(move |listed| (block, listed)))
                .collect();
            let mut reads: Vec<(u64, Vec<u8>)> = lines
                .iter()
                .map(|(block, listed)| (listed.offset, block.start_of(listed.offset)))
                .collect();
            if origin.bytes.read_many(&mut reads).is_err() {
                continue;
            }
            ready.extend(
                lines
                    .iter()
                    .zip(&reads)
                    .filter_map(|((block, listed), (_, bytes))| {
                        let severity = self.listed_severity(listed);
                        let line = block.parse_start(listed.at, listed.offset, severity, bytes)?;
                        Some(((listed.block, listed.offset), line))
                    }),
            );
        }
        let mut fetched = self.fetched();
        if fetched.len() + ready.len() > FETCHED_KEPT {
            fetched.clear();
        }
        fetched.extend(ready);
    }

    pub fn first(&self) -> Option<LineId> {
        match self.sealed.first() {
            Some(chunk) => Some(chunk.first),
            None => self.tail.first().map(|entry| entry.id),
        }
    }

    pub fn last(&self) -> Option<LineId> {
        match self.tail.last() {
            Some(entry) => Some(entry.id),
            None => self.sealed.last().map(|chunk| chunk.end),
        }
    }

    pub fn position(&self, id: LineId) -> Result<usize, usize> {
        let in_tail = self.tail.first().is_some_and(|first| id >= first.id);
        let (start, held) = if in_tail {
            (self.sealed_len(), self.tail.clone())
        } else {
            let after = self.sealed.partition_point(|chunk| chunk.first <= id);
            let Some(found) = after.checked_sub(1) else {
                return Err(0);
            };
            let chunk = &self.sealed[found];
            (chunk.start, self.load(chunk))
        };
        held.binary_search_by_key(&id, |entry| entry.id)
            .map(|at| start + at)
            .map_err(|at| start + at)
    }

    pub fn before(&self, id: LineId) -> usize {
        self.position(id).unwrap_or_else(|at| at)
    }

    pub fn severities(&self) -> &[Severity] {
        &self.severities
    }

    pub fn severity(&self, entry: Entry) -> Option<&Severity> {
        let number = entry.severity().checked_sub(1)?;
        self.severities.get(number)
    }

    pub fn record<'a>(&self, entry: Entry, cursor: &'a mut Cursor) -> Record<'a> {
        if let Some((block, index)) = entry.block() {
            if cursor.block.as_ref().is_none_or(|(held, _)| *held != block) {
                cursor.block = self.parsed(block).map(|lines| (block, lines));
            }
            let line = cursor
                .block
                .as_ref()
                .filter(|(held, _)| *held == block)
                .and_then(|(_, lines)| lines.get(index as usize));
            return match line {
                Some(line) => Record {
                    message: &line.message,
                    raw: &line.raw,
                    fields: line
                        .fields
                        .iter()
                        .map(|(name, value)| (&**name, value))
                        .collect(),
                },
                None => Record {
                    message: GONE,
                    raw: GONE,
                    fields: Vec::new(),
                },
            };
        }
        let Some(file) = &self.file else {
            return Record::default();
        };
        decode(cursor.get(file, entry.at, entry.length as usize)).unwrap_or_default()
    }

    pub fn line(&self, at: usize, cursor: &mut Cursor) -> Arc<Line> {
        if let Some(line) = self.listed_line(at) {
            return line;
        }
        let entry = self.entry_with(at, cursor);
        if let Some((block, index)) = entry.block() {
            if let Some(line) = self.alone(at, entry, block, index) {
                return line;
            }
            if let Some(lines) = self.parsed(block)
                && let Some(line) = lines.get(index as usize)
            {
                return line.clone();
            }
        }
        let severity = self.severity(entry).cloned();
        let record = self.record(entry, cursor);
        let raw: Arc<str> = record.raw.into();
        let message = if record.message == record.raw {
            raw.clone()
        } else {
            record.message.into()
        };
        let mut fields = FieldsBuilder::with_capacity(record.fields.len());
        for (name, value) in &record.fields {
            let near = (value.as_ptr() as usize).wrapping_sub(record.raw.as_ptr() as usize);
            fields.add(&raw, Arc::from(*name), value, near);
        }
        Arc::new(Line {
            id: entry.id,
            severity,
            message,
            fields: fields.build(raw.clone()),
            raw,
            fits: entry.fits,
        })
    }

    fn alone(&self, at: usize, entry: Entry, block: u32, index: u32) -> Option<Arc<Line>> {
        if index == NOWHERE || self.is_straight(at) || self.is_served(block) {
            return None;
        }
        if let Some(lines) = self.cache.get(block) {
            return lines.get(index as usize).cloned();
        }
        let severity = self.severity(entry).cloned();
        self.block(block)?
            .line(entry.id.at, entry.id.offset, severity)
    }

    fn holds(&self, id: LineId) -> bool {
        if self.tail.first().is_none_or(|first| id < first.id) {
            let after = self.sealed.partition_point(|chunk| chunk.first <= id);
            let Some(chunk) = after.checked_sub(1).map(|found| &self.sealed[found]) else {
                return false;
            };
            if !chunk.held.iter().any(|held| held.file == id.file_id()) {
                return false;
            }
        }
        self.position(id).is_ok()
    }

    fn number(&mut self, severity: Option<&Severity>) -> u16 {
        let Some(severity) = severity else {
            return 0;
        };
        if let Some(number) = self.numbers.get(severity) {
            return *number;
        }
        let Ok(number) = u16::try_from(self.severities.len() + 1) else {
            return 0;
        };
        Arc::make_mut(&mut self.severities).push(severity.clone());
        Arc::make_mut(&mut self.numbers).insert(severity.clone(), number);
        if LevelSet::default()
            .resolve(severity)
            .is_some_and(|level| level.severity >= LISTED)
        {
            Arc::make_mut(&mut self.listed).push(number);
        }
        number
    }

    fn seal(&mut self, entries: &[Entry]) -> Result<Vec<Sealed>, Problem> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let size = if entries.len() <= CHUNK_LINES {
            entries.len()
        } else {
            entries
                .len()
                .div_ceil(entries.len().div_ceil(CHUNK_LINES * 3 / 4))
        };
        let mut made = Vec::new();
        for piece in entries.chunks(size) {
            let indexed = piece
                .iter()
                .all(|entry| entry.block().is_some())
                .then(|| Arc::new(self.describe(piece)));
            let at = match &indexed {
                Some(indexed) if rebuildable(piece, &indexed.parts) => {
                    self.made += 1;
                    IN_BLOCK | self.made
                }
                _ => {
                    let index = opened(&mut self.index)?;
                    let written = disk::write(&index, piece, self.index_end)
                        .map_err(|error| no_room(&error))?;
                    let at = self.index_end;
                    self.index_end += written;
                    at
                }
            };
            made.push(Sealed {
                first: piece[0].id,
                end: piece[piece.len() - 1].id,
                last: piece[piece.len() - 1].id.at,
                start: 0,
                count: piece.len(),
                at,
                held: tallied(piece),
                unfit: piece.iter().filter(|entry| self.unfit(**entry)).count(),
                indexed,
            });
        }
        Ok(made)
    }

    fn describe(&self, entries: &[Entry]) -> Indexed {
        let mut parts: Vec<Part> = Vec::new();
        let mut listed = Vec::new();
        for (position, entry) in entries.iter().enumerate() {
            let (block, index) = entry.block().unwrap_or((0, NOWHERE));
            match parts.iter_mut().rev().find(|part| part.block == block) {
                Some(part) => {
                    part.last = entry.id;
                    part.count += 1;
                }
                None => parts.push(Part {
                    block,
                    first: entry.id,
                    last: entry.id,
                    count: 1,
                    from: index,
                }),
            }
            if self.listed.contains(&entry.severity)
                && entry.block().is_some_and(|(_, index)| index != NOWHERE)
            {
                listed.push(Listed {
                    position: position as u32,
                    severity: entry.severity,
                    block,
                    at: entry.id.at,
                    offset: entry.id.offset,
                });
            }
        }
        listed.shrink_to_fit();
        Indexed {
            parts,
            listed,
            slices: entries
                .chunks(SLICE)
                .flat_map(|slice| tallied(slice).to_vec())
                .collect(),
        }
    }

    fn renumber(&mut self, from: usize) {
        let sealed = Arc::make_mut(&mut self.sealed);
        let mut start = from
            .checked_sub(1)
            .map_or(0, |before| sealed[before].start + sealed[before].count);
        for chunk in sealed.iter_mut().skip(from) {
            chunk.start = start;
            start += chunk.count;
        }
    }

    fn insert(&mut self, mut added: Vec<Entry>) -> Result<(), Problem> {
        self.refill();
        let split = match (self.sealed.last(), self.tail.first()) {
            (Some(last), _) if self.served(last) => {
                added.partition_point(|entry| entry.id <= last.end)
            }
            (Some(_), Some(boundary)) => added.partition_point(|entry| entry.id < boundary.id),
            _ => 0,
        };
        let later = added.split_off(split);
        let rewrites = !added.is_empty();
        while let Some(last) = added.last() {
            let found = self
                .sealed
                .partition_point(|chunk| chunk.first <= last.id)
                .saturating_sub(1);
            let chunk = &self.sealed[found];
            let from = if found == 0 {
                0
            } else {
                added.partition_point(|entry| entry.id < chunk.first)
            };
            let merged = merge(&self.load(chunk), &added[from..]);
            let pieces = self.seal(&merged)?;
            Arc::make_mut(&mut self.sealed).splice(found..=found, pieces);
            self.renumber(found);
            added.truncate(from);
        }
        if rewrites {
            self.compact()?;
        }
        if later.is_empty() {
            return Ok(());
        }
        let tail = Arc::make_mut(&mut self.tail);
        if tail.last().is_none_or(|last| last.id < later[0].id) {
            tail.extend(later);
        } else {
            *tail = merge(tail, &later);
        }
        while self.tail.len() >= CHUNK_LINES * 2 {
            let full = self.tail[..CHUNK_LINES].to_vec();
            let pieces = self.seal(&full)?;
            let from = self.sealed.len();
            Arc::make_mut(&mut self.sealed).extend(pieces);
            self.renumber(from);
            Arc::make_mut(&mut self.tail).drain(..CHUNK_LINES);
        }
        Ok(())
    }

    fn compact(&mut self) -> Result<(), Problem> {
        let Some(old) = self.index.clone() else {
            return Ok(());
        };
        let bytes = |chunk: &Sealed| (chunk.count * Entry::SIZE) as u64;
        let written = |chunk: &&Sealed| chunk.at & IN_BLOCK == 0;
        let kept: u64 = self.sealed.iter().filter(written).map(bytes).sum();
        if self.index_end <= kept * 3 + SPARE {
            return Ok(());
        }
        let new = Arc::new(scratch().map_err(|error| no_room(&error))?);
        let mut buffer = Vec::new();
        let mut moved = Vec::new();
        let mut end = 0;
        for chunk in self.sealed.iter().filter(written) {
            buffer.resize(chunk.count * Entry::SIZE, 0);
            old.read_exact_at(&mut buffer, chunk.at)
                .and_then(|()| new.write_all_at(&buffer, end))
                .map_err(|error| no_room(&error))?;
            moved.push(end);
            end += bytes(chunk);
        }
        for (chunk, at) in Arc::make_mut(&mut self.sealed)
            .iter_mut()
            .filter(|chunk| chunk.at & IN_BLOCK == 0)
            .zip(moved)
        {
            chunk.at = at;
        }
        self.index = Some(new);
        self.index_end = end;
        self.recent = Recent::default();
        Ok(())
    }

    pub fn stage(&mut self, packed: &mut Packed) -> Result<(), Problem> {
        if packed.bytes.is_empty() {
            return Ok(());
        }
        let file = opened(&mut self.file)?;
        file.write_all_at(&packed.bytes, self.end)
            .map_err(|error| no_room(&error))?;
        for entry in &mut packed.entries {
            if entry.block().is_none() {
                entry.at += self.end;
            }
        }
        self.end += packed.bytes.len() as u64;
        packed.bytes = Vec::new();
        Ok(())
    }

    pub fn add(&mut self, new: impl Into<Packed>) -> Result<Option<usize>, Problem> {
        let mut packed = new.into();
        self.stage(&mut packed)?;
        let Packed {
            mut entries,
            severities,
            blocks,
            ..
        } = packed;
        entries.sort_by_key(|entry| entry.id);
        entries.dedup_by_key(|entry| entry.id);
        if self
            .last()
            .is_some_and(|last| entries.first().is_some_and(|first| first.id <= last))
        {
            entries.retain(|entry| !self.holds(entry.id));
        }
        let Some(first) = entries.first().map(|entry| entry.id) else {
            return Ok(None);
        };
        let numbers: Vec<u16> = severities
            .iter()
            .map(|severity| self.number(Some(severity)))
            .collect();
        let base = self.blocks.len() as u32;
        for entry in &mut entries {
            if let Some((block, index)) = entry.block() {
                entry.at = in_block(block + base, index);
            }
            entry.severity = entry.severity().checked_sub(1).map_or(0, |at| numbers[at]);
        }
        for (number, (block, lines)) in (base..).zip(blocks) {
            Arc::make_mut(&mut self.blocks).push(Some(block));
            if let Some(lines) = lines {
                self.cache.put(number, lines);
            }
        }
        let from = self.before(first);
        self.insert(entries)?;
        Ok(Some(from))
    }

    pub fn remove(&mut self, id: LineId) -> Option<usize> {
        let at = self.position(id).ok()?;
        match at.checked_sub(self.sealed_len()) {
            Some(within) => {
                Arc::make_mut(&mut self.tail).remove(within);
            }
            None => {
                let found = self.chunk_of(at);
                let chunk = &self.sealed[found];
                let mut held = self.load(chunk).to_vec();
                held.remove(at - chunk.start);
                let pieces = self.seal(&held).ok()?;
                Arc::make_mut(&mut self.sealed).splice(found..=found, pieces);
                self.renumber(found);
            }
        }
        Some(at)
    }

    pub fn drop_source(&mut self, source: SourceId) {
        let gone: Vec<bool> = self
            .blocks
            .iter()
            .map(|block| block.as_ref().is_none_or(|block| block.source == source))
            .collect();
        let mut kept = Vec::with_capacity(self.sealed.len());
        for chunk in self.sealed.clone().iter() {
            let whole = chunk.indexed.as_ref().and_then(|indexed| {
                let mut parts = indexed.parts.iter();
                let dropped = parts.next().map(|part| gone[part.block as usize])?;
                parts
                    .all(|part| gone[part.block as usize] == dropped)
                    .then_some(dropped)
            });
            match whole {
                Some(true) => {}
                Some(false) => kept.push(chunk.clone()),
                None => {
                    let held = self.load(chunk);
                    if held.iter().all(|entry| entry.id.source != source) {
                        kept.push(chunk.clone());
                        continue;
                    }
                    let left: Vec<_> = held
                        .iter()
                        .copied()
                        .filter(|entry| entry.id.source != source)
                        .collect();
                    match self.seal(&left) {
                        Ok(pieces) => kept.extend(pieces),
                        Err(_) => kept.push(chunk.clone()),
                    }
                }
            }
        }
        self.sealed = Arc::new(kept);
        self.renumber(0);
        Arc::make_mut(&mut self.tail).retain(|entry| entry.id.source != source);
        for (block, gone) in Arc::make_mut(&mut self.blocks).iter_mut().zip(&gone) {
            if *gone {
                *block = None;
            }
        }
        self.cache.forget(|block| !gone[block as usize]);
        self.answers().0.clear();
        self.fetched().clear();
    }

    #[cfg(test)]
    pub fn retain(&mut self, keep: impl Fn(LineId) -> bool) {
        let mut kept = Vec::with_capacity(self.sealed.len());
        for chunk in self.sealed.clone().iter() {
            let held = self.load(chunk);
            if held.iter().all(|entry| keep(entry.id)) {
                kept.push(chunk.clone());
                continue;
            }
            let left: Vec<_> = held.iter().copied().filter(|e| keep(e.id)).collect();
            match self.seal(&left) {
                Ok(pieces) => kept.extend(pieces),
                Err(_) => kept.push(chunk.clone()),
            }
        }
        self.sealed = Arc::new(kept);
        self.renumber(0);
        Arc::make_mut(&mut self.tail).retain(|entry| keep(entry.id));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pulse_core::{
        Assembler, Cutter, FileInfo, Format, Formats, Index, Kept, SourceId, describe,
    };

    use super::*;
    use crate::{blocks::Origin, testing::TestFormat};

    fn line(at: i64, offset: u64, message: &str) -> Arc<Line> {
        Arc::new(Line {
            id: LineId {
                at,
                source: SourceId(1),
                file: 1,
                offset,
            },
            severity: offset
                .is_multiple_of(2)
                .then(|| Severity::Name(format!("s{}", offset % 6))),
            message: message.into(),
            fields: vec![("k".into(), format!("v{offset}").into())].into(),
            raw: format!("{at} {message} k=v{offset}").into(),
            fits: !offset.is_multiple_of(3),
        })
    }

    fn all(store: &Store) -> Vec<Arc<Line>> {
        let mut cursor = Cursor::default();
        (0..store.len())
            .map(|at| store.line(at, &mut cursor))
            .collect()
    }

    #[derive(Default)]
    struct Far {
        bytes: Vec<u8>,
        singles: AtomicUsize,
        batches: AtomicUsize,
    }

    impl Kept for Far {
        fn read_exact_at(&self, into: &mut [u8], at: u64) -> io::Result<()> {
            self.singles.fetch_add(1, Ordering::SeqCst);
            let (from, length) = (at as usize, into.len());
            into.copy_from_slice(&self.bytes[from..from + length]);
            Ok(())
        }

        fn read_many(&self, wanted: &mut [(u64, Vec<u8>)]) -> io::Result<()> {
            self.batches.fetch_add(1, Ordering::SeqCst);
            for (at, into) in wanted {
                let (from, length) = (*at as usize, into.len());
                into.copy_from_slice(&self.bytes[from..from + length]);
            }
            Ok(())
        }
    }

    impl Index for Far {
        fn pieces(&self) -> Result<Option<Vec<Piece>>, Problem> {
            Ok(None)
        }

        fn end(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn marks(
            &self,
            _: &Asked,
            _: usize,
            _: &dyn Fn() -> bool,
        ) -> Option<Vec<(usize, Vec<u16>)>> {
            None
        }
    }

    #[test]
    fn lines_written_as_they_arrive_read_back_in_time_order() {
        let mut store = Store::default();
        let mut waiting = Packed::default();
        let (streams, each) = (60_i64, 700_i64);
        for stream in 0..streams {
            let lines: Vec<_> = (0..each)
                .map(|n| {
                    let at = n * streams + stream;
                    line(at, at as u64, &format!("from stream {stream}"))
                })
                .collect();
            let mut batch = Packed::from(lines);
            store.stage(&mut batch).unwrap();
            assert!(batch.bytes.is_empty());
            waiting.append(batch);
        }
        store.add(waiting).unwrap();
        let held = all(&store);
        assert_eq!(held.len(), (streams * each) as usize);
        for (at, found) in held.iter().enumerate() {
            assert_eq!(found.id.at, at as i64);
            assert_eq!(
                &*found.message,
                format!("from stream {}", at % streams as usize)
            );
        }
    }

    #[test]
    fn scattered_errors_in_a_served_log_are_fetched_in_one_batch() {
        let padding = "x".repeat(1_000);
        let text: String = (0..2_000)
            .map(|n| {
                let level = if n % 10 == 0 { "error" } else { "info" };
                format!("{n} {level} m{n} {padding}\n")
            })
            .collect();
        let far = Arc::new(Far {
            bytes: text.clone().into_bytes(),
            ..Far::default()
        });
        let format: Arc<dyn Format> = Arc::new(TestFormat);
        let assembler = Assembler::new(
            SourceId(1),
            Formats::new(Some(format.clone()), vec![format]),
            HashMap::new(),
        );
        let info = FileInfo {
            name: "big.log".into(),
            path: "/big.log".into(),
            size: text.len() as u64,
            modified: None,
            identity: None,
            can_read: true,
        };
        let origin = Arc::new(Origin {
            bytes: far.clone(),
            server: Some(far.clone()),
            info: info.clone(),
            number: 1,
            assembler: assembler.fork(),
        });
        let mut parsing = assembler;
        let mut cutter = Cutter::new(None, 512);
        let mut lines = Vec::new();
        let mut offset = 0;
        for line in text.lines() {
            parsing.push(&info, 1, offset, line, &mut lines);
            offset += line.len() as u64 + 1;
        }
        cutter.push(lines);
        let mut blocks: Vec<_> = std::iter::from_fn(|| cutter.cut()).collect();
        blocks.extend(cutter.last(offset));
        let mut store = Store::default();
        for (number, (at, lines)) in blocks.into_iter().enumerate() {
            let piece = describe(at, &lines, None);
            let block = Block {
                origin: origin.clone(),
                source: SourceId(1),
                at: piece.block.clone(),
                piece: number,
            };
            store.add_served(Arc::new(block), &piece).unwrap();
        }
        assert_eq!(store.len(), 2_000);
        let errors: Vec<usize> = (0..2_000).step_by(10).collect();

        store.prepare(errors.iter().copied());
        let mut cursor = Cursor::default();
        for at in errors {
            let line = store.line(at, &mut cursor);
            assert!(line.message.starts_with(&format!("m{at} ")));
        }

        assert_eq!(far.batches.load(Ordering::SeqCst), 1);
        assert_eq!(far.singles.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn tallies_match_a_count_of_every_line() {
        let count = CHUNK_LINES * 4 + 11;
        let lines: Vec<_> = (0..count)
            .map(|n| line(n as i64, n as u64, "text"))
            .collect();
        let mut store = Store::default();
        for batch in lines.chunks(1_000).rev() {
            store.add(batch.to_vec()).unwrap();
        }
        store.remove(lines[9].id);
        store.retain(|id| id.offset % 700 != 0);
        let mut expected = HashMap::new();
        store.each(|entry| *expected.entry(entry.severity()).or_insert(0) += 1);
        for width in [1, 100, 1_000_000] {
            let mut counted = HashMap::new();
            store.tally(
                |first, last| first / width == last / width,
                |held| {
                    assert_eq!(held.first / width, held.last / width);
                    *counted.entry(held.severity).or_insert(0) += held.lines;
                },
            );
            assert_eq!(counted, expected);
        }
    }

    #[test]
    fn any_order_of_batches_gives_the_same_lines() {
        let lines: Vec<_> = (0..60)
            .map(|n| line(n / 3, n as u64, &format!("message {n} ü")))
            .collect();
        let mut once = Store::default();
        once.add(lines.clone()).unwrap();
        assert_eq!(all(&once), lines);
        for step in [1, 7, 11, 13] {
            let mut store = Store::default();
            let mixed: Vec<_> = (0..60).map(|n| lines[(n * step) % 60].clone()).collect();
            for batch in mixed.chunks(7) {
                store.add(batch.to_vec()).unwrap();
                store.add(batch.to_vec()).unwrap();
            }
            assert_eq!(all(&store), lines, "step {step}");
        }
    }

    #[test]
    fn many_chunks_stay_in_order_through_every_change() {
        let count = CHUNK_LINES as u64 * 7 + 5;
        let lines: Vec<_> = (0..count).map(|n| line(n as i64, n, "m")).collect();
        let ids = |store: &Store| {
            let mut ids = Vec::new();
            store.each(|entry| ids.push(entry.id.offset));
            ids
        };
        let mut store = Store::default();
        let half: Vec<_> = lines.iter().step_by(2).cloned().collect();
        let rest: Vec<_> = lines.iter().skip(1).step_by(2).cloned().collect();
        let late = half.len() / 2;
        for batch in half[late..].chunks(700).chain(half[..late].chunks(900)) {
            store.add(batch.to_vec()).unwrap();
        }
        let copy = store.clone();
        for batch in rest.chunks(1_100) {
            store.add(batch.to_vec()).unwrap();
        }
        assert!(store.sealed.len() > 4);
        assert!(store.tail.len() < CHUNK_LINES * 2);
        assert!(store.tail.len() >= CHUNK_LINES);
        assert_eq!(ids(&store), (0..count).collect::<Vec<_>>());
        assert_eq!(ids(&copy), (0..count).step_by(2).collect::<Vec<_>>());
        let mut cursor = Cursor::default();
        for at in [0, 1, CHUNK_LINES, count as usize - 1] {
            let line = &lines[at];
            assert_eq!(store.position(line.id), Ok(at));
            assert_eq!(store.line(at, &mut cursor), *line);
        }
        assert_eq!(store.remove(lines[5].id), Some(5));
        assert_eq!(store.remove(lines[5].id), None);
        assert_eq!(store.position(lines[5].id), Err(5));
        store.retain(|id| id.offset % 1_000 != 0);
        let expected: Vec<_> = (0..count).filter(|n| *n != 5 && n % 1_000 != 0).collect();
        assert_eq!(store.len(), expected.len());
        assert_eq!(ids(&store), expected);
        assert_eq!(store.id(store.len() - 1), lines[count as usize - 1].id);
        store.retain(|id| id.offset < CHUNK_LINES as u64 * 3);
        let end = store.len();
        let written = store.index_end;
        store.add(vec![line(count as i64, count, "last")]).unwrap();
        assert_eq!(store.len(), end + 1);
        assert_eq!(store.index_end, written);
        assert_eq!(store.id(end).offset, count);
    }

    #[test]
    fn a_copy_keeps_its_lines_while_the_original_changes() {
        let mut store = Store::default();
        let long = "x".repeat(CHUNK + 10);
        store
            .add(vec![line(1, 1, &long), line(2, 2, "two")])
            .unwrap();
        let copy = store.clone();
        store.add(vec![line(3, 4, "three")]).unwrap();
        store.retain(|id| id.at != 1);
        assert_eq!(copy.len(), 2);
        assert_eq!(all(&copy)[0].message.len(), long.len());
        assert_eq!(all(&store)[1].message.as_ref(), "three");
    }
}
