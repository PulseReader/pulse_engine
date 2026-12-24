use std::{
    collections::{BTreeMap, HashSet},
    ops::Range,
    sync::Arc,
};

use pulse_core::{Counts, Filter, LevelSet, LineId, Matcher, Row};

use crate::{
    disk::Column,
    store::{Cursor, Store},
};

const CHECK_EVERY: usize = 4_096;
const MARKER: u32 = 1 << 31;
const PRESENT: u16 = 1;
const SHOWN: u16 = 2;
const HIT: u16 = 4;
const LEVEL: u32 = 3;

fn position(row: u32) -> usize {
    (row & !MARKER) as usize
}

pub(crate) struct View {
    pub number: u64,
    pub filter: Filter,
    matcher: Matcher,
    marks: Column<u16>,
    levels: Vec<usize>,
    hits: usize,
    rows: Column<u32>,
    markers: Vec<usize>,
}

#[derive(Clone, Copy)]
pub(crate) struct Lines<'a> {
    pub store: &'a Store,
    pub markers: &'a BTreeMap<LineId, Arc<str>>,
    pub levels: &'a LevelSet,
    pub fields: &'a HashSet<Arc<str>>,
}

pub(crate) fn matcher(filter: &Filter, fields: &HashSet<Arc<str>>) -> Matcher {
    Matcher::new(filter, |name| fields.contains(name))
}

impl View {
    pub fn new(number: u64, filter: Filter, from: &Lines) -> Self {
        Self {
            number,
            matcher: matcher(&filter, from.fields),
            filter,
            marks: Column::default(),
            levels: vec![0; from.levels.iter().len()],
            hits: 0,
            rows: Column::default(),
            markers: Vec::new(),
        }
    }

    pub fn reset(&mut self, from: &Lines) {
        self.matcher = matcher(&self.filter, from.fields);
        self.marks = Column::default();
        self.rows = Column::default();
        self.markers.clear();
        self.levels = vec![0; from.levels.iter().len()];
        self.hits = 0;
    }

    fn judge(&self, from: &Lines, at: usize, cursor: &mut Cursor) -> u16 {
        let entry = from.store.entry_with(at, cursor);
        let id = entry.id;
        let severity = from.store.severity(entry);
        let verdict = if self.matcher.reads_text() {
            let record = from.store.record(entry, cursor);
            self.matcher
                .judge_parts(id, severity, record.message, &record.fields, from.levels)
        } else {
            let none: &[(&str, &str)] = &[];
            self.matcher
                .judge_parts(id, severity, "", none, from.levels)
        };
        verdict.map_or(0, |verdict| {
            let level = verdict.level.map_or(0, |level| level as u16 + 1);
            let shown = if verdict.shown { SHOWN } else { 0 };
            let hit = if verdict.hit { HIT } else { 0 };
            PRESENT | shown | hit | (level << LEVEL)
        })
    }

    fn count(&mut self, mark: u16, add: bool) {
        let step = |count: &mut usize| {
            if add {
                *count += 1;
            } else {
                *count -= 1;
            }
        };
        if let Some(level) = usize::from(mark >> LEVEL).checked_sub(1) {
            step(&mut self.levels[level]);
        }
        if mark & HIT != 0 {
            step(&mut self.hits);
        }
    }

    fn take(&mut self, from: &Lines, at: usize, mark: u16, cursor: &mut Cursor) {
        self.marks.push(mark);
        if mark == 0 {
            return;
        }
        self.count(mark, true);
        if mark & SHOWN == 0 || (self.matcher.hits_only() && mark & HIT == 0) {
            return;
        }
        self.rows.push(at as u32);
        if !from.markers.is_empty()
            && from
                .markers
                .contains_key(&from.store.entry_with(at, cursor).id)
        {
            self.markers.push(self.rows.len());
            self.rows.push(at as u32 | MARKER);
        }
    }

    pub fn update(&mut self, from: &Lines, changed: usize) -> usize {
        self.update_unless(from, changed, || false)
            .unwrap_or_default()
    }

    pub fn update_unless(
        &mut self,
        from: &Lines,
        changed: usize,
        stale: impl Fn() -> bool,
    ) -> Option<usize> {
        let changed = changed.min(self.marks.len()).min(from.store.len());
        for at in changed..self.marks.len() {
            self.count(self.marks.get(at), false);
        }
        self.marks.truncate(changed);
        let keep = self.rows.partition_point(|row| position(row) < changed);
        self.rows.truncate(keep);
        self.markers
            .truncate(self.markers.partition_point(|row| *row < keep));
        let mut cursor = Cursor::default();
        for at in changed..from.store.len() {
            if (at - changed).is_multiple_of(CHECK_EVERY) && stale() {
                return None;
            }
            let mark = self.judge(from, at, &mut cursor);
            self.take(from, at, mark, &mut cursor);
        }
        Some(keep)
    }

    pub fn prepend(&mut self, from: &Lines, count: usize) -> usize {
        let marks = std::mem::take(&mut self.marks);
        let rows = std::mem::take(&mut self.rows);
        let markers = std::mem::take(&mut self.markers);
        let mut cursor = Cursor::default();
        for at in 0..count {
            let mark = self.judge(from, at, &mut cursor);
            self.take(from, at, mark, &mut cursor);
        }
        let added = self.rows.len();
        marks.iter().for_each(|mark| self.marks.push(mark));
        rows.iter()
            .for_each(|row| self.rows.push(row + count as u32));
        self.markers
            .extend(markers.into_iter().map(|row| row + added));
        added
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn lines(&self) -> usize {
        self.rows.len() - self.markers.len()
    }

    pub fn lines_before(&self, row: usize) -> usize {
        row - self.markers.partition_point(|marker| *marker < row)
    }

    pub fn row_of(&self, position_wanted: usize) -> usize {
        self.rows
            .partition_point(|row| position(row) < position_wanted)
    }

    pub fn line_at(&self, row: usize) -> Option<usize> {
        (row < self.rows.len()).then(|| position(self.rows.get(row)))
    }

    pub fn nth_line(&self, wanted: usize) -> Option<usize> {
        let (mut low, mut high) = (0, self.markers.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if self.markers[middle] - middle <= wanted {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        self.line_at(wanted + low)
    }

    pub fn rows(&self, from: &Lines, range: Range<usize>) -> Vec<Row> {
        let mut cursor = Cursor::default();
        let end = range.end.min(self.rows.len());
        (range.start.min(end)..end)
            .map(|row| {
                let row = self.rows.get(row);
                let at = position(row);
                if row & MARKER == 0 {
                    Row::Line {
                        line: from.store.line(at, &mut cursor),
                        hit: self.marks.get(at) & HIT != 0,
                    }
                } else {
                    let after = from.store.id(at);
                    Row::Marker {
                        after,
                        text: from.markers.get(&after).cloned().unwrap_or_default(),
                    }
                }
            })
            .collect()
    }

    pub fn next_hit(&self, from: Option<usize>, forward: bool) -> Option<usize> {
        let len = self.rows.len();
        let wanted = |row: usize| {
            let row = self.rows.get(row);
            let at = position(row);
            (row & MARKER == 0 && self.marks.get(at) & HIT != 0).then_some(at)
        };
        match (from, forward) {
            (Some(from), true) => {
                let start = self.row_of(from + 1);
                (start..len).chain(0..start).find_map(wanted)
            }
            (Some(from), false) => {
                let start = self.row_of(from);
                (0..start).rev().chain((start..len).rev()).find_map(wanted)
            }
            (None, true) => (0..len).find_map(wanted),
            (None, false) => (0..len).rev().find_map(wanted),
        }
    }

    pub fn counts(&self, levels: &LevelSet) -> Counts {
        Counts {
            matches: self.matcher.count(self.hits),
            levels: levels
                .iter()
                .cloned()
                .zip(self.levels.iter().copied())
                .rev()
                .collect(),
        }
    }
}
