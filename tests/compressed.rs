mod common;

use std::{
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use common::{Front, stage};
use pulse_core::{Load, ProblemKind, UNMAPPED};
use pulse_engine::{Command, Update, everything, testing::TestFiles};

const PACKED: &str = "/l/a.log.1.gz";

fn numbered(from: i64, to: i64) -> String {
    (from..to).map(|n| format!("{n} INFO n{n}\n")).collect()
}

fn rotated_and_packed() -> (TestFiles, u64) {
    let files = TestFiles::default();
    let text = numbered(100, 100_100);
    let size = text.len() as u64;
    files.append("/l/a.log.2.gz", &numbered(0, 100));
    files.append(PACKED, &text);
    files.append("/l/a.log", &numbered(100_100, 100_102));
    files.pack("/l/a.log.2.gz");
    files.pack(PACKED);
    (files, size)
}

fn open(files: &TestFiles, load: Load) -> Front {
    let (mut front, _) = stage(files);
    front.add_loading(&["/l/a.log"], load);
    front.open(UNMAPPED, false);
    front.show(everything());
    front
}

fn expected(from: i64, to: i64) -> Vec<String> {
    (from..to).map(|n| format!("n{n}")).collect()
}

fn has_earlier(front: &Front) -> bool {
    front
        .seen
        .iter()
        .rev()
        .find_map(|u| match u {
            Update::Overview { overview, .. } => Some(overview.has_earlier),
            _ => None,
        })
        .unwrap()
}

#[test]
fn the_last_lines_of_a_packed_copy_are_read_from_its_end() {
    let (files, size) = rotated_and_packed();
    let mut front = open(&files, Load::LastLines(5));
    assert_eq!(front.messages(), expected(100_097, 100_102));
    assert!(has_earlier(&front));
    let read = files.bytes_read();
    assert!(read < size / 4, "{read} of {size}");

    front.send(Command::LoadEarlier(front.session));
    front.wait("earlier lines", |u, _| matches!(u, Update::Earlier { .. }));
    assert_eq!(front.messages(), expected(90_097, 100_102));
    let read = files.bytes_read();
    assert!(read < size / 2, "{read} of {size}");
}

#[test]
fn only_the_recent_end_of_a_packed_copy_is_read() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let files = TestFiles::default();
    let mut text = numbered(0, 100_000);
    text.push_str(&format!("{now} INFO recent\n"));
    files.append(PACKED, &text);
    files.append("/l/a.log", &format!("{} INFO live\n", now + 1));
    files.pack(PACKED);
    files.date(PACKED, now);
    let front = open(&files, Load::Last(60_000));
    assert_eq!(front.messages(), ["recent", "live"]);
    let read = files.bytes_read();
    assert!(read < text.len() as u64 / 4, "{read} of {}", text.len());
}

#[test]
fn a_reader_that_cannot_jump_still_loads_the_whole_copy() {
    let (files, size) = rotated_and_packed();
    files.unpack_only_as_it_reads();
    let front = open(&files, Load::LastLines(5));
    assert_eq!(front.messages(), expected(100, 100_102));
    assert!(files.bytes_read() >= size);
}

#[test]
fn a_damaged_copy_is_reported_and_the_rest_loads() {
    let (files, _) = rotated_and_packed();
    files.damage(PACKED);
    let front = open(&files, Load::LastLines(5));
    assert!(front.seen.iter().any(|u| matches!(
        u,
        Update::Problem { problem, .. } if problem.kind == ProblemKind::Unreadable
    )));
    let mut shown = expected(97, 100);
    shown.extend(expected(100_100, 100_102));
    assert_eq!(front.messages(), shown);
}

#[test]
fn a_copy_compressed_after_a_partial_load_repeats_nothing() {
    for streaming in [false, true] {
        let files = TestFiles::default();
        let text = numbered(0, 50);
        files.append("/l/a.log.1", &text);
        files.append("/l/a.log", &numbered(50, 52));
        let mut front = open(&files, Load::LastLines(5));
        assert_eq!(front.messages(), expected(47, 52));

        files.remove("/l/a.log.1");
        files.append(PACKED, &text);
        files.pack(PACKED);
        if streaming {
            files.unpack_only_as_it_reads();
        }
        front.send(Command::LoadEarlier(front.session));
        front.wait("earlier lines", |u, _| matches!(u, Update::Earlier { .. }));
        assert_eq!(front.messages(), expected(0, 52), "streaming {streaming}");
    }
}

fn follow(files: &TestFiles) -> Front {
    let (mut front, _) = stage(files);
    front.add_loading(&["/l/a.log"], Load::Everything);
    front.open(UNMAPPED, true);
    front.show(everything());
    front
}

fn watch(front: &mut Front, long: Duration) {
    let end = Instant::now() + long;
    while Instant::now() < end {
        match front.take() {
            Some(update) => front.seen.push(update),
            None => thread::sleep(Duration::from_millis(2)),
        }
    }
}

#[test]
fn an_archive_with_no_live_log_is_not_reported_as_missing() {
    let files = TestFiles::default();
    files.append(PACKED, &numbered(0, 3));
    let mut front = follow(&files);
    assert_eq!(front.messages(), expected(0, 3));
    watch(&mut front, Duration::from_secs(3));
    assert!(
        !front
            .seen
            .iter()
            .any(|u| matches!(u, Update::Problem { .. }))
    );

    files.append("/l/a.log", &numbered(3, 5));
    front.until_rows("the new live log", |rows| rows.len() >= 5);
    assert!(front.messages().ends_with(&["n3", "n4"]));
}

#[test]
fn a_damaged_newest_copy_does_not_stop_an_empty_live_log() {
    let files = TestFiles::default();
    files.append(PACKED, &numbered(0, 3));
    files.append("/l/a.log", "");
    files.damage(PACKED);
    let mut front = follow(&files);
    files.append("/l/a.log", &numbered(3, 5));
    front.until_rows("the new lines", |rows| rows.len() == 2);
    assert_eq!(front.messages(), expected(3, 5));
}

#[test]
fn a_damaged_copy_does_not_stop_a_truncated_log() {
    let files = TestFiles::default();
    files.append(PACKED, &numbered(0, 3));
    files.append("/l/a.log", &numbered(3, 5));
    files.damage(PACKED);
    let mut front = follow(&files);
    files.truncate("/l/a.log");
    files.append("/l/a.log", &numbered(5, 6));
    front.until_rows("after truncation", |rows| rows.len() >= 4);
    assert_eq!(front.messages(), ["n3", "n4", "a.log was truncated", "n5"]);
}
