use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use pulse_core::{Counts, Filter, LevelSet, Line, LineId, Matcher, Row, Verdict};

const CHECK_EVERY: usize = 4_096;

pub(crate) struct View {
    pub number: u64,
    pub filter: Filter,
    matcher: Matcher,
    marks: Vec<Option<Verdict>>,
    levels: Vec<usize>,
    hits: usize,
    ids: Vec<LineId>,
}

#[derive(Clone, Copy)]
pub(crate) struct Lines<'a> {
    pub lines: &'a [Arc<Line>],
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
            marks: Vec::new(),
            levels: vec![0; from.levels.iter().len()],
            hits: 0,
            ids: Vec::new(),
        }
    }

    pub fn reset(&mut self, from: &Lines) {
        self.matcher = matcher(&self.filter, from.fields);
        self.marks.clear();
        self.ids.clear();
        self.levels = vec![0; from.levels.iter().len()];
        self.hits = 0;
    }

    pub fn update(&mut self, from: &Lines, changed: usize) -> (usize, Vec<Row>) {
        self.update_unless(from, changed, || false)
            .unwrap_or_default()
    }

    pub fn update_unless(
        &mut self,
        from: &Lines,
        changed: usize,
        stale: impl Fn() -> bool,
    ) -> Option<(usize, Vec<Row>)> {
        let changed = changed.min(self.marks.len()).min(from.lines.len());
        for mark in self.marks.drain(changed..).flatten() {
            if let Some(level) = mark.level {
                self.levels[level] -= 1;
            }
            self.hits -= usize::from(mark.hit);
        }
        let keep = match from.lines.get(changed) {
            Some(first) => self.ids.partition_point(|id| *id < first.id),
            None => match from.lines.last() {
                Some(last) => self.ids.partition_point(|id| *id <= last.id),
                None => 0,
            },
        };
        self.ids.truncate(keep);
        let hits_only = self.matcher.hits_only();
        let mut rows = Vec::new();
        for (ix, line) in from.lines[changed..].iter().enumerate() {
            if ix % CHECK_EVERY == 0 && stale() {
                return None;
            }
            let mark = self.matcher.judge(line, from.levels);
            self.marks.push(mark);
            let Some(mark) = mark else { continue };
            if let Some(level) = mark.level {
                self.levels[level] += 1;
            }
            self.hits += usize::from(mark.hit);
            if !mark.shown || (hits_only && !mark.hit) {
                continue;
            }
            self.ids.push(line.id);
            rows.push(Row::Line {
                line: line.clone(),
                hit: mark.hit,
            });
            if let Some(text) = from.markers.get(&line.id) {
                self.ids.push(line.id);
                rows.push(Row::Marker {
                    after: line.id,
                    text: text.clone(),
                });
            }
        }
        Some((keep, rows))
    }

    pub fn prepend(&mut self, from: &Lines, count: usize) -> Vec<Row> {
        let marks = std::mem::take(&mut self.marks);
        let ids = std::mem::take(&mut self.ids);
        let older = Lines {
            lines: &from.lines[..count],
            ..*from
        };
        let (_, rows) = self.update(&older, 0);
        self.marks.extend(marks);
        self.ids.extend(ids);
        rows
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
