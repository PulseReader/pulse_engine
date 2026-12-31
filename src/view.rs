use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Range,
    sync::Arc,
};

use pulse_core::{
    Asked, Counts, FileId, Filter, HIT, LEVEL_AT, LevelSet, LineId, Matcher, Matching, PRESENT,
    Row, SHOWN, marked,
};
use rayon::prelude::*;

use crate::{
    disk::Column,
    store::{Cursor, Entry, GONE, Sketch, Span, Store},
};

const CHECK_EVERY: usize = 4_096;
const AT_ONCE: usize = 8;
const MARKER: u32 = 1 << 31;

fn position(row: u32) -> usize {
    (row & !MARKER) as usize
}

pub(crate) struct View {
    pub number: u64,
    pub filter: Filter,
    matcher: Matcher,
    marks: Column<u16>,
    levels: Vec<usize>,
    other: usize,
    hits: usize,
    rows: Column<u32>,
    markers: Vec<usize>,
    sketched: Vec<(usize, usize)>,
}

#[derive(Clone, Copy)]
pub(crate) struct Lines<'a> {
    pub store: &'a Store,
    pub markers: &'a BTreeMap<LineId, Arc<str>>,
    pub levels: &'a LevelSet,
    pub fields: &'a HashSet<Arc<str>>,
}

fn judge(matcher: &Matcher, from: &Lines, entry: Entry, cursor: &mut Cursor) -> u16 {
    let id = entry.id;
    let severity = from.store.severity(entry);
    let verdict = if matcher.reads_text() {
        let record = from.store.record(entry, cursor);
        matcher.judge_parts(id, severity, record.message, &record.fields, from.levels)
    } else {
        let none: &[(&str, &str)] = &[];
        matcher.judge_parts(id, severity, "", none, from.levels)
    };
    verdict.map_or(0, marked)
}

fn judge_gone(matcher: &Matcher, from: &Lines, entry: Entry) -> u16 {
    let none: &[(&str, &str)] = &[];
    let severity = from.store.severity(entry);
    matcher
        .judge_parts(entry.id, severity, GONE, none, from.levels)
        .map_or(0, marked)
}

fn judge_span(
    matcher: &Matcher,
    from: &Lines,
    span: &Span,
    marks: &HashMap<u32, Arc<Vec<u16>>>,
    hidden: &HashSet<FileId>,
) -> Vec<u16> {
    if let Some(found) = span.marked(marks, hidden) {
        return found;
    }
    let mut cursor = Cursor::default();
    let straight = matches!(span, Span::Straight { .. });
    let reads = matcher.reads_text() && !straight;
    from.store
        .entries_of(span)
        .iter()
        .map(|&entry| match entry.block() {
            Some((block, index)) if reads => {
                match marks
                    .get(&block)
                    .and_then(|marks| marks.get(index as usize))
                {
                    _ if hidden.contains(&entry.id.file_id()) => 0,
                    Some(mark) => *mark,
                    None => judge_gone(matcher, from, entry),
                }
            }
            _ => judge(matcher, from, entry, &mut cursor),
        })
        .collect()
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
            other: 0,
            hits: 0,
            rows: Column::default(),
            markers: Vec::new(),
            sketched: Vec::new(),
        }
    }

    pub fn reset(&mut self, from: &Lines) {
        self.matcher = matcher(&self.filter, from.fields);
        self.marks = Column::default();
        self.rows = Column::default();
        self.markers.clear();
        self.sketched.clear();
        self.levels = vec![0; from.levels.iter().len()];
        self.other = 0;
        self.hits = 0;
    }

    fn show(&mut self, at: usize, mark: u16, unfit: bool) -> bool {
        let mark = if self.filter.only_unfit && !unfit {
            mark & !(SHOWN | HIT)
        } else {
            mark
        };
        self.marks.push(mark);
        if mark == 0 {
            return false;
        }
        self.count(mark, true);
        if mark & SHOWN == 0 || (self.matcher.hits_only() && mark & HIT == 0) {
            return false;
        }
        self.rows.push(at as u32);
        true
    }

    fn passes_over(&self, sketch: &Sketch) -> bool {
        !self.filter.only_unfit || sketch.unfit == 0
    }

    fn sketch(&mut self, from: &Lines, at: usize, sketch: &Sketch) -> bool {
        if !self.passes_over(sketch) {
            return false;
        }
        let range = self.filter.range;
        let (first, last) = (sketch.first.at, sketch.last.at);
        let outside = range.from > last || range.to.is_some_and(|to| to < first);
        if self.matcher.reads_message()
            || self.matcher.field_terms().next().is_some()
            || !(outside || (range.contains(first) && range.contains(last)))
            || from
                .markers
                .range(sketch.first..=sketch.last)
                .next()
                .is_some()
        {
            return false;
        }
        let none: &[(&str, &str)] = &[];
        let mut groups: Vec<(usize, u16, usize)> = Vec::new();
        for held in sketch.held {
            let id = LineId {
                at: first,
                source: held.file.source,
                file: held.file.file,
                offset: 0,
            };
            let severity = held
                .severity
                .checked_sub(1)
                .and_then(|number| from.store.severities().get(number));
            let mark = self
                .matcher
                .judge_parts(id, severity, "", none, from.levels)
                .map_or(0, marked);
            match groups.iter_mut().find(|group| group.0 == held.severity) {
                Some(group) if group.1 == mark => group.2 += held.lines,
                Some(_) => return false,
                None => groups.push((held.severity, mark, held.lines)),
            }
        }
        let listed: HashSet<usize> = sketch
            .listed
            .iter()
            .map(|listed| usize::from(listed.severity))
            .collect();
        let unlisted = || groups.iter().filter(|group| !listed.contains(&group.0));
        let mut kinds = unlisted().map(|group| group.1 & (PRESENT | SHOWN | HIT));
        if let Some(kind) = kinds.next()
            && kinds.any(|other| other != kind)
        {
            return false;
        }
        let mut rest = unlisted().flat_map(|group| std::iter::repeat_n(group.1, group.2));
        let mut wanted = sketch.listed.iter().peekable();
        for within in 0..sketch.count {
            let mark = match wanted.next_if(|listed| listed.position as usize == within) {
                Some(listed) => groups
                    .iter()
                    .find(|group| group.0 == usize::from(listed.severity))
                    .map_or(0, |group| group.1),
                None => rest.next().unwrap_or(0),
            };
            self.show(at + within, mark, false);
        }
        self.sketched.push((at, at + sketch.count));
        true
    }

    fn looked_up(
        &mut self,
        from: &Lines,
        at: usize,
        sketch: &Sketch,
        known: &HashMap<u32, Matching>,
    ) -> bool {
        let Some(block) = sketch.block else {
            return false;
        };
        if from.store.is_served(block) || !self.passes_over(sketch) {
            return false;
        }
        let none = Matching::default();
        let matching = known.get(&block).unwrap_or(&none);
        let range = self.filter.range;
        let (first, last) = (sketch.first.at, sketch.last.at);
        let plain = !self.matcher.reads_message()
            && range.contains(first)
            && range.contains(last)
            && from
                .markers
                .range(sketch.first..=sketch.last)
                .next()
                .is_none();
        if !matching.is_empty() && !plain {
            return false;
        }
        for within in 0..sketch.count {
            let mark = matching.severity(within).map_or(0, |number| {
                let severity = usize::from(number)
                    .checked_sub(1)
                    .and_then(|number| from.store.severities().get(number));
                self.matcher
                    .judge_indexed(sketch.first, severity, from.levels)
                    .map_or(0, marked)
            });
            self.show(at + within, mark, false);
        }
        self.sketched.push((at, at + sketch.count));
        true
    }

    fn asked(&self, from: &Lines) -> Asked {
        let mut filter = self.filter.clone();
        filter.hidden_files.clear();
        filter.only_matches = false;
        filter.only_unfit = false;
        let mut fields: Vec<String> = from.fields.iter().map(|name| name.to_string()).collect();
        fields.sort();
        Asked {
            filter,
            levels: from.levels.clone(),
            fields,
        }
    }

    fn answered(
        &mut self,
        from: &Lines,
        at: usize,
        sketch: &Sketch,
        query: &mut Option<Asked>,
        stale: &dyn Fn() -> bool,
    ) -> bool {
        let Some(block) = sketch.block.filter(|block| from.store.is_served(*block)) else {
            return false;
        };
        if !self.passes_over(sketch)
            || from
                .markers
                .range(sketch.first..=sketch.last)
                .next()
                .is_some()
        {
            return false;
        }
        let marks = if self.filter.hidden_files.contains(&sketch.first.file_id()) {
            None
        } else {
            let query = query.get_or_insert_with(|| self.asked(from));
            let Some(marks) = from.store.answer(block, query, stale) else {
                return false;
            };
            Some(marks)
        };
        for within in 0..sketch.count {
            let mark = marks
                .as_ref()
                .and_then(|marks| marks.get(within).copied())
                .unwrap_or(0);
            self.show(at + within, mark, false);
        }
        self.sketched.push((at, at + sketch.count));
        true
    }

    fn count(&mut self, mark: u16, add: bool) {
        let step = |count: &mut usize| {
            if add {
                *count += 1;
            } else {
                *count -= 1;
            }
        };
        match usize::from(mark >> LEVEL_AT).checked_sub(1) {
            Some(level) => step(&mut self.levels[level]),
            None if mark & PRESENT != 0 => step(&mut self.other),
            None => {}
        }
        if mark & HIT != 0 {
            step(&mut self.hits);
        }
    }

    fn take(&mut self, from: &Lines, at: usize, mark: u16, cursor: &mut Cursor) {
        let unfit = self.filter.only_unfit && mark != 0 && from.store.is_unfit(at, cursor);
        if self.show(at, mark, unfit)
            && !from.markers.is_empty()
            && from
                .markers
                .contains_key(&from.store.entry_with(at, cursor).id)
        {
            self.markers.push(self.rows.len());
            self.rows.push(at as u32 | MARKER);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn judge_batch(
        &mut self,
        from: &Lines,
        at: usize,
        end: usize,
        query: &Asked,
        apart: bool,
        stale: &dyn Fn() -> bool,
        cursor: &mut Cursor,
    ) -> usize {
        let most = rayon::current_num_threads().min(AT_ONCE);
        let mut spans = Vec::with_capacity(most);
        let mut next = at;
        while spans.len() < most && next < end {
            if apart
                && !spans.is_empty()
                && from
                    .store
                    .sketch(next)
                    .is_some_and(|sketch| sketch.block.is_some())
            {
                break;
            }
            let Some(span) = from.store.span(next) else {
                break;
            };
            next = span.end();
            spans.push(span);
        }
        let reads = self.matcher.reads_text();
        let filter = &self.filter;
        let mut wanted: Vec<u32> = spans
            .iter()
            .flat_map(|span| span.blocks(reads, &filter.hidden_files))
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        let mut marks: HashMap<u32, Arc<Vec<u16>>> = wanted
            .iter()
            .filter(|number| from.store.is_served(**number))
            .filter_map(|number| Some((*number, from.store.answer(*number, query, stale)?)))
            .collect();
        let local: Vec<(u32, Arc<Vec<u16>>)> = wanted
            .par_iter()
            .filter(|number| !marks.contains_key(number))
            .filter_map(|number| Some((*number, from.store.block_marks(*number, query)?)))
            .collect();
        marks.extend(local);
        let judged: Vec<Vec<u16>> = spans
            .par_iter()
            .map(|span| {
                let matcher = matcher(filter, from.fields);
                judge_span(&matcher, from, span, &marks, &filter.hidden_files)
            })
            .collect();
        for (span, found) in spans.iter().zip(judged) {
            for (position, mark) in (span.start()..).zip(found) {
                if position >= at && position < end {
                    self.take(from, position, mark, cursor);
                }
            }
        }
        next.min(end)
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
        let mut changed = changed.min(self.marks.len()).min(from.store.len());
        if let Some((start, _)) = self
            .sketched
            .iter()
            .find(|(start, end)| *start < changed && changed < *end)
        {
            changed = *start;
        }
        self.sketched.retain(|(start, _)| *start < changed);
        for at in changed..self.marks.len() {
            self.count(self.marks.get(at), false);
        }
        self.marks.truncate(changed);
        let keep = self.rows.partition_point(|row| position(row) < changed);
        self.rows.truncate(keep);
        self.markers
            .truncate(self.markers.partition_point(|row| *row < keep));
        let mut cursor = Cursor::default();
        let terms: Vec<_> = self.matcher.field_terms().cloned().collect();
        let known = if terms.is_empty() {
            None
        } else {
            from.store.matching(&terms, changed, &stale)
        };
        let mut query = None;
        let mut at = changed;
        let mut check = changed;
        while at < from.store.len() {
            if at >= check {
                if stale() {
                    return None;
                }
                check = at + CHECK_EVERY;
            }
            if let Some(sketch) = from.store.sketch(at) {
                let looked_up = known
                    .as_ref()
                    .is_some_and(|known| self.looked_up(from, at, &sketch, known));
                if looked_up
                    || self.sketch(from, at, &sketch)
                    || self.answered(from, at, &sketch, &mut query, &stale)
                {
                    at += sketch.count;
                    continue;
                }
                if stale() {
                    return None;
                }
            }
            if self.matcher.reads_text() || from.store.is_straight(at) {
                let asked = query.get_or_insert_with(|| self.asked(from));
                let (end, apart) = (from.store.len(), known.is_some());
                at = self.judge_batch(from, at, end, asked, apart, &stale, &mut cursor);
                continue;
            }
            let entry = from.store.entry_with(at, &mut cursor);
            let mark = judge(&self.matcher, from, entry, &mut cursor);
            self.take(from, at, mark, &mut cursor);
            at += 1;
        }
        Some(keep)
    }

    pub fn prepend(&mut self, from: &Lines, count: usize) -> usize {
        let marks = std::mem::take(&mut self.marks);
        let rows = std::mem::take(&mut self.rows);
        let markers = std::mem::take(&mut self.markers);
        let sketched = std::mem::take(&mut self.sketched);
        let mut cursor = Cursor::default();
        let mut query = None;
        let mut at = 0;
        while at < count {
            if self.matcher.reads_text() || from.store.is_straight(at) {
                let asked = query.get_or_insert_with(|| self.asked(from));
                at = self.judge_batch(from, at, count, asked, false, &|| false, &mut cursor);
                continue;
            }
            let entry = from.store.entry_with(at, &mut cursor);
            let mark = judge(&self.matcher, from, entry, &mut cursor);
            self.take(from, at, mark, &mut cursor);
            at += 1;
        }
        let added = self.rows.len();
        marks.iter().for_each(|mark| self.marks.push(mark));
        rows.iter()
            .for_each(|row| self.rows.push(row + count as u32));
        self.markers
            .extend(markers.into_iter().map(|row| row + added));
        self.sketched = sketched
            .into_iter()
            .map(|(start, end)| (start + count, end + count))
            .collect();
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

    pub fn picked(
        &self,
        from: &Lines,
        spans: &[(LineId, LineId)],
        left_out: &[LineId],
        most: usize,
    ) -> (Vec<usize>, usize) {
        let mut ranges: Vec<_> = spans
            .iter()
            .map(|&(first, last)| {
                let end = from.store.position(last).map_or_else(|at| at, |at| at + 1);
                self.row_of(from.store.before(first))..self.row_of(end)
            })
            .collect();
        ranges.sort_unstable_by_key(|range| range.start);
        let mut apart: Vec<Range<usize>> = Vec::new();
        for range in ranges {
            match apart.last_mut() {
                Some(held) if range.start <= held.end => held.end = held.end.max(range.end),
                _ => apart.push(range),
            }
        }
        let skipped: HashSet<usize> = left_out
            .iter()
            .filter_map(|id| from.store.position(*id).ok())
            .collect();
        let dropped = skipped
            .iter()
            .filter(|&&at| {
                let row = self.row_of(at);
                self.line_at(row) == Some(at) && apart.iter().any(|range| range.contains(&row))
            })
            .count();
        let total: usize = apart
            .iter()
            .map(|range| self.lines_before(range.end) - self.lines_before(range.start))
            .sum();
        let positions = apart
            .into_iter()
            .flatten()
            .map(|row| self.rows.get(row))
            .filter(|row| row & MARKER == 0)
            .map(position)
            .filter(|at| !skipped.contains(at))
            .take(most)
            .collect();
        (positions, total - dropped)
    }

    pub fn rows(&self, from: &Lines, range: Range<usize>) -> Vec<Row> {
        let mut cursor = Cursor::default();
        let end = range.end.min(self.rows.len());
        let shown = (range.start.min(end)..end).map(|row| self.rows.get(row));
        from.store
            .prepare(shown.filter(|row| row & MARKER == 0).map(position));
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
            other: self.other,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use pulse_core::{
        Assembler, Cutter, FileInfo, Format, Formats, Kept, Line, Selection, Severity, SourceId,
    };

    use super::*;
    use crate::{
        blocks::{BLOCK_LINES, Block, Origin},
        store::Packed,
        testing::TestFormat,
    };

    fn line(n: u64) -> Arc<Line> {
        let message = format!("request {n} from worker {}", n % 13);
        Arc::new(Line {
            id: LineId {
                at: n as i64 / 3,
                source: SourceId(1),
                file: 1,
                offset: n,
            },
            severity: Some(Severity::Name(
                ["debug", "info", "error"][n as usize % 3].into(),
            )),
            raw: format!("{message} k={}", n % 7).into(),
            message: message.into(),
            fields: vec![("k".into(), (n % 7).to_string().into())].into(),
            fits: true,
        })
    }

    fn seen(view: &View) -> (Vec<u32>, Vec<u16>, Vec<usize>, usize, usize) {
        (
            view.rows.iter().collect(),
            view.marks.iter().collect(),
            view.levels.clone(),
            view.other,
            view.hits,
        )
    }

    #[test]
    fn lines_checked_on_several_threads_come_out_as_on_one() {
        let mut store = Store::default();
        store
            .add((0..40_000).map(line).collect::<Vec<_>>())
            .unwrap();
        let levels = LevelSet::default();
        let fields = HashSet::from(["k".into()]);
        let markers = BTreeMap::from([(line(12_345).id, "restarted".into())]);
        let from = Lines {
            store: &store,
            markers: &markers,
            levels: &levels,
            fields: &fields,
        };
        let pool = |threads| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap()
        };
        for (text, hidden) in [("k=3", ""), ("worker 7", "Debug"), ("k=3 request 1", "")] {
            let filter = Filter {
                text: text.into(),
                match_case: false,
                regex: false,
                only_matches: false,
                only_unfit: false,
                range: Selection::everything(i64::MIN),
                hidden_files: Default::default(),
                hidden_levels: [hidden.to_string()].into_iter().collect(),
            };
            let mut one = View::new(1, filter.clone(), &from);
            pool(1).install(|| one.update(&from, 0));
            assert!(one.hits > 0, "{text}");
            let mut several = View::new(2, filter, &from);
            pool(4).install(|| several.update(&from, 0));
            assert_eq!(seen(&several), seen(&one), "{text}");
            pool(4).install(|| several.update(&from, 5_000));
            assert_eq!(seen(&several), seen(&one), "{text} from the middle");
        }
    }

    struct Counted {
        bytes: Vec<u8>,
        reads: Arc<AtomicUsize>,
    }

    impl Kept for Counted {
        fn read_exact_at(&self, into: &mut [u8], at: u64) -> io::Result<()> {
            if into.len() > 8 * 1024 {
                self.reads.fetch_add(1, Ordering::SeqCst);
            }
            let (from, length) = (at as usize, into.len());
            into.copy_from_slice(&self.bytes[from..from + length]);
            Ok(())
        }
    }

    fn add_in_blocks(
        store: &mut Store,
        source: u32,
        times: impl Iterator<Item = i64>,
        reads: &Arc<AtomicUsize>,
    ) -> (Vec<Arc<Line>>, usize) {
        let text: String = times
            .map(|at| {
                let level = ["debug", "info", "error"][at as usize % 3];
                let trace = if source % 2 == 1 && at % 701 == 0 {
                    "    continued on the next line\n"
                } else {
                    ""
                };
                format!(
                    "{at} {level} request from worker{} k={}\n{trace}",
                    at % 13,
                    at % 7
                )
            })
            .collect();
        let format: Arc<dyn Format> = Arc::new(TestFormat);
        let assembler = Assembler::new(
            SourceId(source),
            Formats::new(Some(format.clone()), vec![format]),
            HashMap::new(),
        );
        let info = FileInfo {
            name: format!("{source}.log"),
            path: format!("/{source}.log"),
            size: text.len() as u64,
            modified: None,
            identity: None,
            can_read: true,
        };
        let origin = Arc::new(Origin {
            bytes: Arc::new(Counted {
                bytes: text.clone().into_bytes(),
                reads: reads.clone(),
            }),
            server: None,
            info: info.clone(),
            number: 1,
            assembler: assembler.fork(),
        });
        let mut parsing = assembler;
        let mut cutter = Cutter::new(None, BLOCK_LINES);
        let mut lines = Vec::new();
        let mut offset = 0;
        for line in text.lines() {
            parsing.push(&info, 1, offset, line, &mut lines);
            offset += line.len() as u64 + 1;
        }
        cutter.push(lines.clone());
        let mut blocks: Vec<_> = std::iter::from_fn(|| cutter.cut()).collect();
        blocks.extend(cutter.last(offset));
        let count = blocks.len();
        for (at, held) in blocks {
            let block = Block {
                origin: origin.clone(),
                source: SourceId(source),
                at,
                piece: 0,
            };
            store
                .add(Packed::indexed(Arc::new(block), Arc::new(held)))
                .unwrap();
        }
        (lines, count)
    }

    fn expected(lines: &[Arc<Line>], filter: &Filter, from: &Lines) -> (Vec<u32>, Vec<u16>) {
        let matcher = matcher(filter, from.fields);
        let marks: Vec<u16> = lines
            .iter()
            .map(|line| matcher.judge(line, from.levels).map_or(0, marked))
            .collect();
        let marks: Vec<u16> = marks
            .into_iter()
            .zip(lines)
            .map(|(mark, line)| {
                if filter.only_unfit && line.fits {
                    mark & !(SHOWN | HIT)
                } else {
                    mark
                }
            })
            .collect();
        let rows = marks
            .iter()
            .enumerate()
            .filter(|(_, mark)| **mark & SHOWN != 0 && (!matcher.hits_only() || **mark & HIT != 0))
            .map(|(at, _)| at as u32)
            .collect();
        (rows, marks)
    }

    fn same<T: PartialEq + std::fmt::Debug>(found: Vec<T>, wanted: &[T], what: &str) {
        let differs = found.iter().zip(wanted).position(|(a, b)| a != b);
        assert!(
            differs.is_none() && found.len() == wanted.len(),
            "{what}: {} against {} at {differs:?}: {:?} against {:?}",
            found.len(),
            wanted.len(),
            differs.map(|at| &found[at]),
            differs.map(|at| &wanted[at]),
        );
    }

    fn matches(view: &View, rows: &[u32], marks: &[u16], what: &str) {
        let flags = |mark: u16| mark & (PRESENT | SHOWN | HIT);
        same(
            view.marks.iter().map(flags).collect(),
            &marks.iter().map(|mark| flags(*mark)).collect::<Vec<_>>(),
            what,
        );
        same(view.rows.iter().collect(), rows, what);
        let mut levels = vec![0; view.levels.len()];
        let (mut other, mut hits) = (0, 0);
        for mark in marks {
            match usize::from(mark >> LEVEL_AT).checked_sub(1) {
                Some(level) => levels[level] += 1,
                None if mark & PRESENT != 0 => other += 1,
                None => {}
            }
            if mark & HIT != 0 {
                hits += 1;
            }
        }
        assert_eq!(
            (&view.levels, view.other, view.hits),
            (&levels, other, hits),
            "{what}"
        );
    }

    fn filters(hidden: FileId) -> Vec<Filter> {
        let plain = Filter {
            text: String::new(),
            match_case: false,
            regex: false,
            only_matches: false,
            only_unfit: false,
            range: Selection::everything(i64::MIN),
            hidden_files: Default::default(),
            hidden_levels: Default::default(),
        };
        let with = |change: &dyn Fn(&mut Filter)| {
            let mut filter = plain.clone();
            change(&mut filter);
            filter
        };
        vec![
            plain.clone(),
            with(&|f| f.text = "worker7".into()),
            with(&|f| {
                f.text = "worker7".into();
                f.only_matches = true;
            }),
            with(&|f| f.text = "k=3".into()),
            with(&|f| {
                f.text = "worker1[0-2]".into();
                f.regex = true;
                f.only_matches = true;
            }),
            with(&|f| f.hidden_levels = ["Info".to_string()].into_iter().collect()),
            with(&|f| {
                f.text = "worker2".into();
                f.hidden_files = [hidden].into_iter().collect();
            }),
            with(&|f| f.only_unfit = true),
            with(&|f| {
                f.text = "worker7".into();
                f.only_unfit = true;
            }),
        ]
    }

    #[test]
    fn many_logs_mixed_in_time_are_searched_with_each_block_read_once() {
        let reads = Arc::new(AtomicUsize::new(0));
        let mut store = Store::default();
        let mut lines = Vec::new();
        let mut blocks = 0;
        for source in 0..5 {
            let times = (0..4_000).map(|n| 20_000 + n * 5 + i64::from(source));
            let (added, count) = add_in_blocks(&mut store, source + 1, times, &reads);
            lines.extend(added);
            blocks += count;
        }
        let (alone, count) = add_in_blocks(&mut store, 7, 60_000..70_000, &reads);
        lines.extend(alone);
        blocks += count;
        let loose: Vec<Arc<Line>> = (0..2_000)
            .map(|n| {
                let mut held = (*line(n)).clone();
                held.id.at = 20_000 + n as i64 * 9;
                held.id.source = SourceId(9);
                held.fits = n % 11 != 0;
                Arc::new(held)
            })
            .collect();
        store.add(loose.clone()).unwrap();
        lines.extend(loose);
        lines.sort_by_key(|line| line.id);
        assert_eq!(store.len(), lines.len());

        let levels = LevelSet::default();
        let fields = HashSet::from(["k".into()]);
        let markers = BTreeMap::new();
        let hidden = lines
            .iter()
            .find(|line| line.id.source == SourceId(3))
            .map(|line| line.id.file_id())
            .unwrap();
        for filter in filters(hidden) {
            let from = Lines {
                store: &store,
                markers: &markers,
                levels: &levels,
                fields: &fields,
            };
            let (rows, marks) = expected(&lines, &filter, &from);
            reads.store(0, Ordering::SeqCst);
            let mut view = View::new(1, filter.clone(), &from);
            view.update(&from, 0);
            assert!(reads.load(Ordering::SeqCst) <= blocks, "{}", filter.text);
            matches(&view, &rows, &marks, &filter.text);
            view.update(&from, 4_321);
            matches(&view, &rows, &marks, &filter.text);
        }
        let mut cursor = Cursor::default();
        for at in (0..lines.len()).step_by(977) {
            assert_eq!(store.line(at, &mut cursor), lines[at], "line {at}");
        }

        let filter = filters(hidden).swap_remove(1);
        let mut view = {
            let from = Lines {
                store: &store,
                markers: &markers,
                levels: &levels,
                fields: &fields,
            };
            let mut view = View::new(1, filter.clone(), &from);
            view.update(&from, 0);
            view
        };
        let (mut earlier, _) = add_in_blocks(&mut store, 11, (0..9_000).map(|n| n * 2), &reads);
        let (more, _) = add_in_blocks(&mut store, 12, (0..9_000).map(|n| n * 2 + 1), &reads);
        earlier.extend(more);
        let count = earlier.len();
        lines.extend(earlier);
        lines.sort_by_key(|line| line.id);
        let from = Lines {
            store: &store,
            markers: &markers,
            levels: &levels,
            fields: &fields,
        };
        view.prepend(&from, count);
        let (rows, marks) = expected(&lines, &filter, &from);
        matches(&view, &rows, &marks, "prepended");
    }
}
