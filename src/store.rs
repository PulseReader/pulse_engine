use std::{collections::HashMap, fs::File, io, os::unix::fs::FileExt, sync::Arc};

use pulse_core::{FileId, Line, LineId, Millis, Problem, ProblemKind, Severity, SourceId};

use crate::disk::{self, Fixed, Recent, scratch};

const CHUNK: usize = 256 * 1024;
const SAME: u32 = u32::MAX;
const CHUNK_LINES: usize = 4_096;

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
}

#[derive(Default)]
pub(crate) struct Cursor {
    bytes: Vec<u8>,
    start: u64,
    chunk: Option<(usize, Arc<Vec<Entry>>)>,
}

impl Cursor {
    fn get(&mut self, file: &File, at: u64, length: usize) -> &[u8] {
        let held = self.start + self.bytes.len() as u64;
        if at < self.start || at + length as u64 > held {
            self.bytes.resize(length.max(CHUNK), 0);
            let mut read = 0;
            while read < self.bytes.len() {
                match file.read_at(&mut self.bytes[read..], at + read as u64) {
                    Ok(0) | Err(_) => break,
                    Ok(more) => read += more,
                }
            }
            self.bytes.truncate(read);
            self.start = at;
        }
        let from = (at - self.start) as usize;
        self.bytes.get(from..from + length).unwrap_or_default()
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

fn decode(mut bytes: &[u8]) -> Option<Record<'_>> {
    let bytes = &mut bytes;
    let raw = sized(bytes)?;
    let length = number(bytes)?;
    let message = if length == SAME {
        raw
    } else {
        text(bytes, length)?
    };
    let count = number(bytes)?;
    let mut fields = Vec::with_capacity(count as usize);
    for _ in 0..count {
        fields.push((sized(bytes)?, sized(bytes)?));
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

fn encode(into: &mut Vec<u8>, line: &Line) {
    put(into, &line.raw);
    if line.message == line.raw {
        into.extend_from_slice(&SAME.to_le_bytes());
    } else {
        put(into, &line.message);
    }
    into.extend_from_slice(&(line.fields.len() as u32).to_le_bytes());
    for (name, value) in &line.fields {
        put(into, name);
        put(into, value);
    }
}

fn no_room(error: &io::Error) -> Problem {
    Problem::new(
        ProblemKind::DiskFull,
        format!("New lines can’t be kept: {error}."),
        "Free some space in the temporary folder, then open the source again.",
    )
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

#[derive(Clone, Debug)]
struct Sealed {
    first: LineId,
    last: Millis,
    start: usize,
    count: usize,
    at: u64,
    held: Arc<[Held]>,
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

    fn read(&self, chunk: &Sealed) -> Vec<Entry> {
        match &self.index {
            Some(index) => disk::read(index, chunk.at, chunk.count),
            None => vec![Entry::default(); chunk.count],
        }
    }

    fn load(&self, chunk: &Sealed) -> Arc<Vec<Entry>> {
        self.recent.get(chunk.at, || self.read(chunk))
    }

    fn refill(&mut self) {
        while self.tail.len() < CHUNK_LINES {
            let Some(last) = self.sealed.last() else {
                break;
            };
            let mut held = self.read(last);
            held.extend_from_slice(&self.tail);
            self.tail = Arc::new(held);
            Arc::make_mut(&mut self.sealed).pop();
        }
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
            } else {
                let entries = self.read(chunk);
                entries.into_iter().for_each(|entry| with(entry.into()));
            }
        }
        self.tail.iter().for_each(|entry| with((*entry).into()));
    }

    pub fn id(&self, at: usize) -> LineId {
        self.entry(at).id
    }

    pub fn first(&self) -> Option<LineId> {
        (self.len() > 0).then(|| self.id(0))
    }

    pub fn last(&self) -> Option<LineId> {
        self.len().checked_sub(1).map(|at| self.id(at))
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
        let Some(file) = &self.file else {
            return Record::default();
        };
        decode(cursor.get(file, entry.at, entry.length as usize)).unwrap_or_default()
    }

    pub fn line(&self, at: usize, cursor: &mut Cursor) -> Arc<Line> {
        let entry = self.entry_with(at, cursor);
        let severity = self.severity(entry).cloned();
        let record = self.record(entry, cursor);
        let raw: Arc<str> = record.raw.into();
        let message = if record.message == record.raw {
            raw.clone()
        } else {
            record.message.into()
        };
        Arc::new(Line {
            id: entry.id,
            severity,
            message,
            fields: record
                .fields
                .iter()
                .map(|(name, value)| (Arc::from(*name), Arc::from(*value)))
                .collect(),
            raw,
            fits: entry.fits,
        })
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
        number
    }

    fn seal(&mut self, entries: &[Entry]) -> Result<Vec<Sealed>, Problem> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let index = opened(&mut self.index)?;
        let size = if entries.len() <= CHUNK_LINES {
            entries.len()
        } else {
            entries
                .len()
                .div_ceil(entries.len().div_ceil(CHUNK_LINES * 3 / 4))
        };
        let mut made = Vec::new();
        for piece in entries.chunks(size) {
            let written =
                disk::write(&index, piece, self.index_end).map_err(|error| no_room(&error))?;
            made.push(Sealed {
                first: piece[0].id,
                last: piece[piece.len() - 1].id.at,
                held: tallied(piece),
                start: 0,
                count: piece.len(),
                at: self.index_end,
            });
            self.index_end += written;
        }
        Ok(made)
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
        let split = match self.tail.first() {
            Some(boundary) if !self.sealed.is_empty() => {
                added.partition_point(|entry| entry.id < boundary.id)
            }
            _ => 0,
        };
        let later = added.split_off(split);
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

    pub fn add(&mut self, mut new: Vec<Arc<Line>>) -> Result<Option<usize>, Problem> {
        new.sort_by_key(|line| line.id);
        new.dedup_by_key(|line| line.id);
        if self
            .last()
            .is_some_and(|last| new.first().is_some_and(|first| first.id <= last))
        {
            new.retain(|line| self.position(line.id).is_err());
        }
        let Some(first) = new.first().map(|line| line.id) else {
            return Ok(None);
        };
        let file = opened(&mut self.file)?;
        let mut bytes = Vec::new();
        let mut added = Vec::with_capacity(new.len());
        for line in &new {
            let start = bytes.len();
            encode(&mut bytes, line);
            added.push(Entry {
                id: line.id,
                at: self.end + start as u64,
                length: (bytes.len() - start) as u32,
                severity: self.number(line.severity.as_ref()),
                fits: line.fits,
            });
        }
        file.write_all_at(&bytes, self.end)
            .map_err(|error| no_room(&error))?;
        self.end += bytes.len() as u64;
        let from = self.before(first);
        self.insert(added)?;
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
    use pulse_core::SourceId;

    use super::*;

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
            fields: vec![("k".into(), format!("v{offset}").into())],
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
