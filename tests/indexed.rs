mod common;

use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use common::{Front, filter};
use pulse_core::{
    Change, Counts, Filter, LevelSet, Line, LineId, Load, Row, Selection, SourceId, UNMAPPED,
};
use pulse_engine::{
    Command, Update, everything,
    testing::{TestFiles, TestKeeper, TestServers, parts},
};
use pulse_sources::LocalFiles;

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("pulse-indexed-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn log(lines: usize, tag: &str) -> String {
    let mut text = String::new();
    let padding = "x".repeat(800);
    for n in 0..lines {
        let at = 1_700_000_000_000_i64 + n as i64 * 1_000;
        let level = match n % 97 {
            0 => "FATAL",
            5 | 40 => "ERROR",
            11 | 60 => "WARN",
            n if n % 3 == 0 => "DEBUG",
            _ => "INFO",
        };
        text.push_str(&format!(
            "{at} {level} {tag} event {n} {padding} status={}\n",
            200 + n % 7 * 50
        ));
        if n % 97 == 5 {
            text.push_str("    at handler (server.js:10)\n");
        }
    }
    text
}

fn open_real(paths: &[&Path]) -> Front {
    let keeper = TestKeeper::default();
    let mut parts = parts(&TestFiles::default(), &TestServers::default(), &keeper);
    parts.this_computer = Arc::new(LocalFiles::new());
    let mut front = Front::start(parts);
    let paths: Vec<_> = paths.iter().map(|path| path.to_str().unwrap()).collect();
    front.add_loading(&paths, Load::Everything);
    front.open(UNMAPPED, true);
    front
}

fn open_in_memory(files: &[(&str, &str)]) -> Front {
    let held = TestFiles::default();
    files
        .iter()
        .for_each(|(path, text)| held.append(path, text));
    let keeper = TestKeeper::default();
    let mut front = Front::start(parts(&held, &TestServers::default(), &keeper));
    let paths: Vec<_> = files.iter().map(|(path, _)| *path).collect();
    front.add_loading(&paths, Load::Everything);
    front.open(UNMAPPED, true);
    front
}

type Seen = (Vec<(i64, u64, String, String, usize)>, usize, Counts);

fn page(front: &mut Front, filter: Filter, from: Option<LineId>) -> Seen {
    static REQUEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(10);
    let request = REQUEST.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    front.send(Command::Fetch {
        session: front.session,
        request,
        filter,
        from,
        before: 0,
        after: 100_000,
    });
    let update = front.wait(
        "a page",
        |u, _| matches!(u, Update::Page { request: r, .. } if *r == request),
    );
    let Update::Page {
        lines,
        total,
        counts,
        ..
    } = update
    else {
        unreachable!()
    };
    let lines = lines
        .iter()
        .map(|line: &Arc<Line>| {
            (
                line.id.at,
                line.id.offset,
                line.message.to_string(),
                format!("{:?}{:?}{}", line.severity, line.fields, line.raw),
                line.id.source.0 as usize,
            )
        })
        .collect();
    (lines, total, counts)
}

fn filters() -> Vec<(&'static str, Filter)> {
    let levels = LevelSet::default();
    let hide = |names: &[&str]| Filter {
        hidden_levels: levels
            .iter()
            .filter(|level| names.iter().any(|n| level.name.eq_ignore_ascii_case(n)))
            .map(|level| level.name.to_string())
            .collect(),
        ..everything()
    };
    let between = |from: i64, to: i64| Filter {
        range: Selection {
            from: 1_700_000_000_000 + from * 1_000,
            to: Some(1_700_000_000_000 + to * 1_000),
        },
        ..everything()
    };
    vec![
        ("everything", everything()),
        ("only bad", hide(&["info", "debug", "trace", "warn"])),
        ("no bad", hide(&["error", "fatal"])),
        ("no debug", hide(&["debug"])),
        ("no info or debug", hide(&["info", "debug"])),
        ("a span", between(3_000, 9_000)),
        ("a word", filter("event 41")),
        ("a field", filter("status=500")),
        ("a number", filter("status>=450")),
        ("nothing", filter("status=999")),
        ("level query", filter("level>=error")),
        ("a field and a level", filter("status=500 level=error")),
        ("a field and a word", filter("status>=450 event 11")),
        ("unfit", unfit(&[], "")),
        ("unfit and no errors", unfit(&["error"], "")),
        ("unfit and a word", unfit(&[], "handler")),
    ]
}

fn unfit(hidden: &[&str], text: &str) -> Filter {
    Filter {
        only_unfit: true,
        hidden_levels: LevelSet::default()
            .iter()
            .filter(|level| hidden.iter().any(|n| level.name.eq_ignore_ascii_case(n)))
            .map(|level| level.name.to_string())
            .collect(),
        ..filter(text)
    }
}

fn same(real: &mut Front, memory: &mut Front) {
    for (name, filter) in filters() {
        let found = page(real, filter.clone(), None);
        let expected = page(memory, filter, None);
        assert_eq!(found.1, expected.1, "{name}: total");
        assert_eq!(found.2, expected.2, "{name}: counts");
        assert!(found.0 == expected.0, "{name}: lines differ");
    }
}

fn drawn(front: &mut Front) -> Vec<(u64, usize, u32, u32)> {
    front.show(everything());
    while front.take().is_some_and(|update| {
        front.seen.push(update);
        true
    }) {}
    let overview = front.seen.iter().rev().find_map(|update| match update {
        Update::Overview { overview, .. } => Some(overview.clone()),
        _ => None,
    });
    overview
        .unwrap()
        .sources
        .iter()
        .flat_map(|source| &source.files)
        .map(|file| {
            (
                file.file.source.0 as u64,
                file.lines,
                file.bins.iter().map(|bin| bin.total).sum(),
                file.bins.iter().map(|bin| bin.errors).sum(),
            )
        })
        .collect()
}

fn shown(front: &mut Front, filter: Filter) -> Vec<String> {
    front.show(filter);
    front.messages().into_iter().map(str::to_string).collect()
}

#[test]
fn a_large_file_read_in_full_shows_the_same_lines_as_a_copied_one() {
    let folder = Folder::new("one");
    let text = log(14_000, "one");
    fs::write(folder.file("app.log"), &text).unwrap();
    let mut real = open_real(&[&folder.file("app.log")]);
    let mut memory = open_in_memory(&[("/l/app.log", &text)]);
    same(&mut real, &mut memory);
    assert_eq!(drawn(&mut real), drawn(&mut memory));
    for (name, filter) in filters() {
        assert_eq!(
            shown(&mut real, filter.clone()),
            shown(&mut memory, filter),
            "{name}"
        );
    }
    let traces = text.matches("    at handler").count();
    for front in [&mut real, &mut memory] {
        assert_eq!(page(front, unfit(&[], ""), None).1, traces);
        assert_eq!(page(front, unfit(&["error"], ""), None).1, 0);
    }
}

#[test]
fn two_large_files_are_merged_by_time() {
    let folder = Folder::new("two");
    let (first, second) = (log(12_000, "first"), log(11_000, "second"));
    fs::write(folder.file("a.log"), &first).unwrap();
    fs::write(folder.file("b.log"), &second).unwrap();
    let mut real = open_real(&[&folder.file("a.log"), &folder.file("b.log")]);
    let mut memory = open_in_memory(&[("/l/a.log", &first), ("/l/b.log", &second)]);
    same(&mut real, &mut memory);
    assert_eq!(drawn(&mut real), drawn(&mut memory));
    for front in [&mut real, &mut memory] {
        front.show(everything());
        front.send(Command::Change(Change::RemoveSource(SourceId(1))));
        front.until_rows("only the second file", |rows| {
            matches!(rows.first(), Some(Row::Line { line, .. }) if line.id.source == SourceId(2))
        });
    }
    same(&mut real, &mut memory);
}

#[test]
fn lines_added_after_a_full_read_are_followed() {
    let folder = Folder::new("followed");
    fs::write(folder.file("app.log"), log(12_000, "old")).unwrap();
    let mut real = open_real(&[&folder.file("app.log")]);
    real.show(filter("status=500"));
    let before = page(&mut real, filter("status=500"), None).1;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(folder.file("app.log"))
        .unwrap();
    file.write_all(b"1800000000000 ERROR new one status=500\n")
        .unwrap();
    drop(file);
    real.until_rows("the new line", |rows| {
        rows.last().is_some_and(
            |row| matches!(row, Row::Line { line, .. } if line.message.as_ref() == "new one"),
        )
    });
    assert_eq!(page(&mut real, filter("status=500"), None).1, before + 1);
}

#[test]
fn lines_stay_readable_after_the_file_is_renamed() {
    let folder = Folder::new("renamed");
    let text = log(12_000, "old");
    fs::write(folder.file("app.log"), &text).unwrap();
    let mut real = open_real(&[&folder.file("app.log")]);
    fs::rename(folder.file("app.log"), folder.file("app.log.1")).unwrap();
    fs::write(folder.file("app.log"), "").unwrap();
    let found = page(&mut real, everything(), None);
    assert!(found.0[0].2.starts_with("old event 0"));
    assert_eq!(found.1, 12_124);
}

#[test]
fn a_file_emptied_in_place_is_read_again() {
    let folder = Folder::new("emptied");
    fs::write(folder.file("app.log"), log(12_000, "old")).unwrap();
    let mut real = open_real(&[&folder.file("app.log")]);
    real.show(everything());
    let mut file = fs::File::create(folder.file("app.log")).unwrap();
    file.write_all(log(3, "new").as_bytes()).unwrap();
    drop(file);
    real.until_rows("only the new lines", |rows| rows.len() == 3);
    assert!(real.messages()[0].starts_with("new event 0"));
}
