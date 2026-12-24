mod common;

use common::{Front, stage};
use pulse_core::{Load, UNMAPPED};
use pulse_engine::{Command, Update, everything, testing::TestFiles};

fn numbered(from: i64, to: i64) -> String {
    (from..to).map(|n| format!("{n} INFO n{n}\n")).collect()
}

fn expected(from: i64, to: i64) -> Vec<String> {
    (from..to).map(|n| format!("n{n}")).collect()
}

fn open(files: &TestFiles, path: &str, load: Load) -> Front {
    let (mut front, _) = stage(files);
    front.add_loading(&[path], load);
    front.open(UNMAPPED, true);
    front.show(everything());
    front
}

fn lines(front: &Front) -> Vec<&str> {
    front
        .messages()
        .into_iter()
        .filter(|message| message.starts_with('n'))
        .collect()
}

fn markers(front: &Front) -> Vec<&str> {
    front
        .messages()
        .into_iter()
        .filter(|message| !message.starts_with('n'))
        .collect()
}

fn until(front: &mut Front, count: usize) {
    front.until_rows("the lines", |rows| {
        rows.iter()
            .filter(|row| matches!(row, pulse_core::Row::Line { .. }))
            .count()
            >= count
    });
}

fn names(front: &mut Front, wanted: usize) -> Vec<String> {
    let found = |u: &Update| match u {
        Update::Overview { overview, .. } => {
            let names: Vec<String> = overview.sources[0]
                .files
                .iter()
                .map(|file| file.name.clone())
                .collect();
            Some(names)
        }
        _ => None,
    };
    let complete = |names: &Vec<String>| names.len() == wanted;
    if let Some(names) = front.seen.iter().rev().find_map(found)
        && complete(&names)
    {
        return names;
    }
    let update = front.wait("the file names", |u, _| {
        found(u).is_some_and(|names| complete(&names))
    });
    found(&update).unwrap()
}

fn dated_logs() -> TestFiles {
    let files = TestFiles::default();
    files.append("/l/app.log-20261222.gz", &numbered(0, 3));
    files.pack("/l/app.log-20261222.gz");
    files.append("/l/app.log-20261223", &numbered(3, 6));
    files.append("/l/app.log", &numbered(6, 8));
    files
}

#[test]
fn dated_copies_belong_to_their_log() {
    let files = dated_logs();
    let mut front = open(&files, "/l/app.log-20261223", Load::Everything);
    assert_eq!(lines(&front), expected(0, 8));
    assert_eq!(
        names(&mut front, 3),
        ["app.log-20261222.gz", "app.log-20261223", "app.log"]
    );
}

#[test]
fn a_log_renamed_with_a_date_is_followed() {
    for identities in [true, false] {
        let files = dated_logs();
        if !identities {
            files.without_identities();
        }
        let mut front = open(&files, "/l/app.log", Load::Everything);
        files.rename("/l/app.log", "/l/app.log-20261224");
        files.append("/l/app.log", &numbered(8, 10));
        until(&mut front, 10);
        assert_eq!(lines(&front), expected(0, 10), "identities {identities}");
        assert_eq!(markers(&front), ["app.log became app.log-20261224"]);
        assert_eq!(
            names(&mut front, 4),
            [
                "app.log-20261222.gz",
                "app.log-20261223",
                "app.log-20261224",
                "app.log"
            ]
        );
    }
}

#[test]
fn dated_copies_made_while_away_are_not_missed() {
    let files = dated_logs();
    let mut front = open(&files, "/l/app.log", Load::Everything);
    files.set_down(true);
    front.wait("the lost connection", |u, _| {
        matches!(u, Update::Status { status, .. } if matches!(status, pulse_core::Status::Retrying { .. }))
    });
    files.rename("/l/app.log", "/l/app.log-20261224");
    files.append("/l/app.log-20261224", &numbered(8, 9));
    files.append("/l/app.log-20261225", &numbered(9, 11));
    files.append("/l/app.log", &numbered(11, 12));
    files.set_down(false);
    until(&mut front, 12);
    assert_eq!(lines(&front), expected(0, 12));
}

#[test]
fn a_new_file_each_day_is_followed() {
    for identities in [true, false] {
        let files = TestFiles::default();
        if !identities {
            files.without_identities();
        }
        files.append("/l/app-2026-12-22.log", &numbered(0, 3));
        files.append("/l/app-2026-12-23.log", &numbered(3, 5));
        let mut front = open(&files, "/l/app-2026-12-23.log", Load::Everything);
        assert_eq!(lines(&front), expected(0, 5));

        files.append("/l/app-2026-12-23.log", &numbered(5, 6));
        files.append("/l/app-2026-12-24.log", &numbered(6, 8));
        until(&mut front, 8);
        assert_eq!(lines(&front), expected(0, 8), "identities {identities}");
        assert_eq!(markers(&front), ["app-2026-12-24.log started"]);

        files.append("/l/app-2026-12-24.log", &numbered(8, 9));
        until(&mut front, 9);
        assert_eq!(lines(&front), expected(0, 9));
        assert_eq!(
            names(&mut front, 3),
            [
                "app-2026-12-22.log",
                "app-2026-12-23.log",
                "app-2026-12-24.log"
            ]
        );
    }
}

#[test]
fn days_that_passed_while_away_are_not_missed() {
    let files = TestFiles::default();
    files.append("/l/app-20261222.log", &numbered(0, 2));
    let mut front = open(&files, "/l/app-20261222.log", Load::Everything);
    files.set_down(true);
    front.wait("the lost connection", |u, _| {
        matches!(u, Update::Status { status, .. } if matches!(status, pulse_core::Status::Retrying { .. }))
    });
    files.append("/l/app-20261223.log", &numbered(2, 4));
    files.append("/l/app-20261224.log", &numbered(4, 6));
    files.set_down(false);
    until(&mut front, 6);
    assert_eq!(lines(&front), expected(0, 6));
}

#[test]
fn earlier_lines_come_from_the_right_dated_copy() {
    for identities in [true, false] {
        let files = TestFiles::default();
        if !identities {
            files.without_identities();
        }
        files.append("/l/app.log-20261222", &numbered(0, 3));
        files.append("/l/app.log-20261223", &numbered(3, 9));
        files.append("/l/app.log", &numbered(9, 11));
        let mut front = open(&files, "/l/app.log", Load::LastLines(4));
        assert_eq!(lines(&front), expected(7, 11));
        files.rename("/l/app.log-20261223", "/l/app.log-20261223.gz");
        files.pack("/l/app.log-20261223.gz");
        front.send(Command::LoadEarlier(front.session));
        front.wait("earlier lines", |u, _| matches!(u, Update::Earlier { .. }));
        assert_eq!(lines(&front), expected(0, 11), "identities {identities}");
    }
}
