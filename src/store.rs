use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use pulse_core::{Line, LineId, Problem, ProblemKind, Severity};

const CHUNK: usize = 256 * 1024;
const SAME: u32 = u32::MAX;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Entry {
    pub id: LineId,
    at: u64,
    length: u32,
    severity: u16,
    fits: bool,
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

fn scratch(folder: &Path) -> io::Result<File> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(folder)?;
    let path = folder.join(format!(
        "lines-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)?;
    fs::remove_file(&path)?;
    Ok(file)
}

fn no_room(error: &io::Error) -> Problem {
    Problem::new(
        ProblemKind::DiskFull,
        format!("New lines can’t be kept: {error}."),
        "Free some space in the temporary folder, then open the source again.",
    )
}

#[derive(Clone, Default)]
pub(crate) struct Store {
    entries: Arc<Vec<Entry>>,
    severities: Arc<Vec<Severity>>,
    numbers: Arc<HashMap<Severity, u16>>,
    file: Option<Arc<File>>,
    end: u64,
}

impl Store {
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn id(&self, at: usize) -> LineId {
        self.entries[at].id
    }

    pub fn first(&self) -> Option<LineId> {
        self.entries.first().map(|entry| entry.id)
    }

    pub fn position(&self, id: LineId) -> Result<usize, usize> {
        self.entries.binary_search_by_key(&id, |entry| entry.id)
    }

    pub fn before(&self, id: LineId) -> usize {
        self.entries.partition_point(|entry| entry.id < id)
    }

    pub fn severities(&self) -> &[Severity] {
        &self.severities
    }

    pub fn severity(&self, at: usize) -> Option<&Severity> {
        let number = self.entries[at].severity().checked_sub(1)?;
        self.severities.get(number)
    }

    pub fn record<'a>(&self, at: usize, cursor: &'a mut Cursor) -> Record<'a> {
        let entry = self.entries[at];
        let Some(file) = &self.file else {
            return Record::default();
        };
        decode(cursor.get(file, entry.at, entry.length as usize)).unwrap_or_default()
    }

    pub fn line(&self, at: usize, cursor: &mut Cursor) -> Arc<Line> {
        let entry = self.entries[at];
        let severity = self.severity(at).cloned();
        let record = self.record(at, cursor);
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

    pub fn add(&mut self, mut new: Vec<Arc<Line>>) -> Result<Option<usize>, Problem> {
        new.sort_by_key(|line| line.id);
        new.dedup_by_key(|line| line.id);
        if self
            .entries
            .last()
            .is_some_and(|last| new.first().is_some_and(|first| first.id <= last.id))
        {
            new.retain(|line| self.position(line.id).is_err());
        }
        let Some(first) = new.first().map(|line| line.id) else {
            return Ok(None);
        };
        let file = match &self.file {
            Some(file) => file.clone(),
            None => {
                let file = scratch(&std::env::temp_dir().join("PulseReader"))
                    .map_err(|error| no_room(&error))?;
                self.file.insert(Arc::new(file)).clone()
            }
        };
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
        let entries = Arc::make_mut(&mut self.entries);
        if from == entries.len() {
            entries.append(&mut added);
            return Ok(Some(from));
        }
        let mut old = entries.split_off(from).into_iter().peekable();
        entries.reserve(old.len() + added.len());
        for entry in added {
            while let Some(earlier) = old.next_if(|held| held.id < entry.id) {
                entries.push(earlier);
            }
            entries.push(entry);
        }
        entries.extend(old);
        Ok(Some(from))
    }

    pub fn remove(&mut self, id: LineId) -> Option<usize> {
        let at = self.position(id).ok()?;
        Arc::make_mut(&mut self.entries).remove(at);
        Some(at)
    }

    pub fn retain(&mut self, keep: impl Fn(LineId) -> bool) {
        Arc::make_mut(&mut self.entries).retain(|entry| keep(entry.id));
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
