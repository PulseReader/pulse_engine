mod common;

use std::{
    fs,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use common::{Front, filter, question, stage};
use pulse_core::{
    Answer, Change, FieldKey, FieldRole, FileInfo, Format, Level, LevelSet, Load, Location, Parsed,
    Place, ProblemKind, Row, Sample, Secret, SignIn, SourceId, Status, UNMAPPED, group_files,
};
use pulse_engine::{
    Command, Diagnostics, Engine, Update, everything,
    testing::{TestFiles, TestFormat, TestKeeper, TestServers, parts},
};

struct Fragile;

impl Format for Fragile {
    fn name(&self) -> &str {
        "Fragile"
    }

    fn parse(&self, line: &str, _: &FileInfo) -> Option<Parsed> {
        assert!(!line.contains("boom"), "boom secret-token");
        None
    }
}

fn remote(servers: &TestServers) -> Command {
    Command::AddRemote {
        project: UNMAPPED,
        location: Location::Server("prod".into()),
        sets: group_files(servers.files.list("/var/log").unwrap()),
        load: Load::Everything,
    }
}

fn failed(update: &Update, kind: ProblemKind) -> bool {
    matches!(update, Update::Status { status: Status::Failed(p), .. } if p.kind == kind)
}

fn retrying(update: &Update) -> bool {
    matches!(
        update,
        Update::Status {
            status: Status::Retrying { .. },
            ..
        }
    )
}

fn shows(rows: &[Row], text: &str) -> bool {
    rows.iter()
        .any(|row| matches!(row, Row::Line { line, .. } if &*line.message == text))
}

fn times(front: &Front, text: &str) -> usize {
    front.messages().iter().filter(|m| **m == text).count()
}

#[test]
fn a_panic_in_a_reader_is_reported_and_the_rest_carries_on() {
    let files = TestFiles::default();
    files.append("/l/bad.log", "1 INFO boom\n");
    files.append("/l/good.log", "2 INFO fine\n");
    let folder = std::env::temp_dir().join(format!("pulse-diagnostics-{}", std::process::id()));
    let log = folder.join("engine.log");
    let mut parts = parts(&files, &TestServers::default(), &TestKeeper::default());
    parts.formats = vec![Arc::new(Fragile), Arc::new(TestFormat)];
    parts.diagnostics = Some(Diagnostics::at(&log));
    let mut front = Front::start(parts);
    front.add(&["/l/good.log", "/l/bad.log"]);
    front.open(UNMAPPED, false);
    assert!(front.seen.iter().any(|u| failed(u, ProblemKind::Internal)));
    front.show(everything());
    front.until_rows("the good line", |rows| shows(rows, "fine"));
    assert!(front.engine.stop(Duration::from_secs(1)));

    let written = fs::read_to_string(&log).unwrap();
    fs::remove_dir_all(&folder).unwrap();
    for expected in [
        "engine started",
        "session 1: problem Internal",
        "failed Internal",
        "engine stopped",
    ] {
        assert!(written.contains(expected), "{expected} in {written}");
    }
    for private in ["boom", "secret-token", "fine", "bad.log", "/l/"] {
        assert!(!written.contains(private), "{private} in {written}");
    }
}

#[test]
fn the_diagnostic_log_stays_small() {
    let folder = std::env::temp_dir().join(format!("pulse-small-{}", std::process::id()));
    let log = folder.join("engine.log");
    for _ in 0..40 {
        let mut parts = parts(
            &TestFiles::default(),
            &TestServers::default(),
            &TestKeeper::default(),
        );
        parts.diagnostics = Some(Diagnostics::limited(&log, 300));
        assert!(Engine::start(parts).stop(Duration::from_secs(1)));
    }
    let held: Vec<u64> = fs::read_dir(&folder)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .collect();
    fs::remove_dir_all(&folder).unwrap();
    assert_eq!(held.len(), 2);
    assert!(held.iter().all(|size| *size < 400), "{held:?}");
}

#[test]
fn ten_dropped_connections_lose_no_lines() {
    let local = TestFiles::default();
    local.append("/l/local.log", "1 INFO local 0\n");
    let mut servers = TestServers {
        trusted: true,
        ..Default::default()
    };
    servers.known = vec![TestServers::server("prod", SignIn::Agent)];
    servers
        .files
        .append("/var/log/app.log", "1 INFO remote 0\n");
    let mut front = Front::start(parts(&local, &servers, &TestKeeper::default()));
    front.add(&["/l/local.log"]);
    front.send(remote(&servers));
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("both first lines", |rows| rows.len() >= 2);

    let mut written = 0;
    let mut markers = 0;
    for drop in 1..=10 {
        servers.files.set_down(true);
        front.wait("a retry", |u, _| retrying(u));
        written += 1;
        let while_away = format!("remote {written}");
        servers.files.append(
            "/var/log/app.log",
            &format!("{drop}100 INFO {while_away}\n"),
        );
        if drop % 3 == 0 {
            servers.files.rotate("/var/log/app.log", 20);
            markers += 1;
            written += 1;
            servers.files.append(
                "/var/log/app.log",
                &format!("{drop}200 INFO remote {written}\n"),
            );
        }
        local.append("/l/local.log", &format!("{drop}300 INFO local {drop}\n"));
        let message = format!("local {drop}");
        front.until_rows("the local line", |rows| shows(rows, &message));
        servers.files.set_down(false);
        front.send(Command::TryNow {
            session: front.session,
            source: SourceId(2),
        });
        let message = format!("remote {written}");
        front.until_rows("the remote line", |rows| shows(rows, &message));
    }
    for n in 0..=written {
        assert_eq!(times(&front, &format!("remote {n}")), 1, "remote {n}");
    }
    for n in 0..=10 {
        assert_eq!(times(&front, &format!("local {n}")), 1, "local {n}");
    }
    let shown = front
        .rows
        .iter()
        .filter(|row| matches!(row, Row::Marker { .. }))
        .count();
    assert_eq!(shown, markers);
}

#[test]
fn each_retry_waits_longer() {
    let mut servers = TestServers {
        trusted: true,
        ..Default::default()
    };
    servers.known = vec![TestServers::server("prod", SignIn::Agent)];
    servers.files.append("/var/log/app.log", "1 INFO remote\n");
    let add = remote(&servers);
    servers.files.set_down(true);
    let mut front = Front::start(parts(
        &TestFiles::default(),
        &servers,
        &TestKeeper::default(),
    ));
    front.send(add);
    front.send(Command::Open {
        request: 1,
        project: UNMAPPED,
        sources: None,
        stream: true,
    });
    let mut at = Vec::new();
    for _ in 0..3 {
        let update = front.wait("a retry", |u, _| retrying(u));
        let Update::Status {
            status: Status::Retrying { at: next },
            ..
        } = update
        else {
            unreachable!()
        };
        at.push((next, Instant::now()));
    }
    let gap = |a: usize, b: usize| at[b].1.duration_since(at[a].1).as_millis();
    assert!((900..1600).contains(&gap(0, 1)), "{}", gap(0, 1));
    assert!((1900..2600).contains(&gap(1, 2)), "{}", gap(1, 2));
    assert!((3900..4600).contains(&(at[2].0 - at[1].0)));
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn connecting_again_says_why_it_failed_and_retrying_on_its_own_does_not() {
    let mut servers = TestServers {
        trusted: true,
        ..Default::default()
    };
    servers.known = vec![TestServers::server("prod", SignIn::Agent)];
    servers.files.append("/var/log/app.log", "1 INFO remote\n");
    let add = remote(&servers);
    let mut front = Front::start(parts(
        &TestFiles::default(),
        &servers,
        &TestKeeper::default(),
    ));
    front.send(add);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the first line", |rows| shows(rows, "remote"));
    let session = front.session;
    let source = SourceId(1);
    let told = |u: &Update| matches!(u, Update::ConnectFailed { .. });

    servers.files.set_down(true);
    front.wait("a retry", |u, _| retrying(u));
    front.wait("a second retry", |u, _| retrying(u));
    assert!(!front.seen.iter().any(told));

    front.send(Command::TryNow { session, source });
    let why = front.wait("the reason", |u, _| told(u));
    assert!(matches!(why, Update::ConnectFailed { problem, .. } if !problem.what.is_empty()),);

    front.send(Command::Disconnect { session, source });
    front.wait("the disconnect", |u, _| {
        matches!(
            u,
            Update::Status {
                status: Status::Disconnected,
                ..
            }
        )
    });
    front.seen.clear();
    front.send(Command::TryNow { session, source });
    front.wait("the reason after disconnecting", |u, _| told(u));
}

#[test]
fn a_wrong_password_is_not_tried_again() {
    let mut servers = TestServers {
        password: "right".into(),
        ..Default::default()
    };
    servers.known = vec![TestServers::server("prod", SignIn::Password)];
    servers.files.append("/var/log/app.log", "1 INFO remote\n");
    let mut front = Front::start(parts(
        &TestFiles::default(),
        &servers,
        &TestKeeper::default(),
    ));
    front.send(remote(&servers));
    front.send(Command::Open {
        request: 1,
        project: UNMAPPED,
        sources: None,
        stream: true,
    });
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Trust,
    });
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Secret(Secret::new("wrong".into())),
    });
    front.wait("the refusal", |u, _| failed(u, ProblemKind::SignInRefused));
    thread::sleep(Duration::from_millis(1500));
    while let Some(update) = front.take() {
        assert!(!retrying(&update), "{update:?}");
        assert!(!matches!(update, Update::Question { .. }), "{update:?}");
    }
    assert_eq!(servers.connections.load(Ordering::Relaxed), 0);
}

#[test]
fn a_deleted_file_is_reported_and_picked_up_again() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO before\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the first line", |rows| shows(rows, "before"));
    files.remove("/l/a.log");
    front.wait("the warning", |u, _| {
        matches!(u, Update::Problem { problem, .. } if problem.kind == ProblemKind::NotFound)
    });
    assert!(shows(&front.rows, "before"));
    files.append("/l/a.log", "2 INFO after\n");
    front.until_rows("the new line", |rows| shows(rows, "after"));
    assert_eq!(times(&front, "before"), 1);
    assert_eq!(times(&front, "after"), 1);
}

#[test]
fn lost_read_access_is_reported_and_can_be_retried() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO before\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the first line", |rows| shows(rows, "before"));
    files.forbid("/l/a.log");
    files.append("/l/a.log", "2 INFO hidden\n");
    front.wait("the failure", |u, _| failed(u, ProblemKind::NotAllowed));
    files.allow("/l/a.log");
    front.send(Command::TryNow {
        session: front.session,
        source: SourceId(1),
    });
    front.until_rows("both lines", |rows| shows(rows, "hidden"));
    assert_eq!(times(&front, "before"), 1);
}

#[test]
fn a_failed_save_is_reported_and_tried_again() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO one\n");
    let (mut front, keeper) = stage(&files);
    keeper.full.store(true, Ordering::Relaxed);
    front.add(&["/l/a.log"]);
    front.wait("the full disk", |u, _| {
        matches!(u, Update::Problem { problem, .. } if problem.kind == ProblemKind::DiskFull)
    });
    keeper.full.store(false, Ordering::Relaxed);
    assert!(front.engine.stop(Duration::from_secs(1)));
    assert_eq!(keeper.workspace.lock().unwrap().sources.len(), 1);
}

#[test]
fn odd_bytes_and_commands_about_nothing_do_no_harm() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO ok\r\n\n\u{0}\u{1}\u{7f}\n");
    files.append("/l/a.log", &"x".repeat(3_000_000));
    files.append("/l/a.log", "\n2 INFO end\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log", "/l/missing.log"]);
    front.send(Command::AddFiles {
        project: UNMAPPED,
        paths: vec!["/".into()],
        load: Load::Everything,
    });
    front.open(UNMAPPED, false);
    let session = front.session;
    front.send(Command::LoadEarlier(session));
    for command in [
        Command::Follow {
            session,
            source: SourceId(99),
            on: true,
        },
        Command::TryNow {
            session,
            source: SourceId(99),
        },
        Command::Change(Change::RemoveSource(SourceId(99))),
        Command::Answer {
            question: 99,
            answer: Answer::Trust,
        },
        Command::Connect(TestServers::server("nowhere", SignIn::Agent)),
        Command::Browse {
            location: Location::Server("unknown".into()),
            folder: "../..".into(),
        },
        Command::Undo,
        Command::Undo,
    ] {
        front.send(command);
    }
    front.show(filter("end"));
    front.show(pulse_core::Filter {
        regex: true,
        ..filter("(")
    });
    front.show(everything());
    front.until_rows("the last line", |rows| shows(rows, "2 INFO end"));
    assert!(front.rows.len() >= 5);
}

#[test]
fn typing_quickly_leaves_only_the_last_result() {
    let files = TestFiles::default();
    let mut text = String::new();
    for n in 0..200_000 {
        text.push_str(&format!("{n} INFO line number {n}\n"));
    }
    files.append("/l/big.log", &text);
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/big.log"], Load::Everything);
    front.open(UNMAPPED, false);
    let typed = "number 19999";
    let session = front.session;
    for view in 1..=10 {
        front.send(Command::Show {
            session,
            view,
            filter: pulse_core::Filter {
                only_matches: true,
                ..filter(&typed[..view as usize + 2])
            },
        });
    }
    front.wait("the last result", |u, _| {
        matches!(u, Update::Rows { view: 10, .. })
    });
    thread::sleep(Duration::from_millis(500));
    while let Some(update) = front.take() {
        assert!(
            !matches!(update, Update::Rows { view, .. } if view != 10),
            "an older result came late"
        );
    }
    assert_eq!(front.rows.len(), 11);
}

#[test]
fn lines_arriving_or_leaving_during_a_search_are_taken_into_account() {
    let files = TestFiles::default();
    let mut text = String::new();
    for n in 0..100_000 {
        text.push_str(&format!("{n} INFO kept {n}\n"));
    }
    files.append("/l/a.log", &text);
    files.append("/l/b.log", "50 INFO removed\n");
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/a.log", "/l/b.log"], Load::Everything);
    front.open(UNMAPPED, true);
    let session = front.session;
    front.send(Command::Show {
        session,
        view: 1,
        filter: everything(),
    });
    files.append("/l/b.log", "70 INFO middle\n");
    files.append("/l/a.log", "100000 INFO late\n");
    front.until_rows("both new lines", |rows| {
        rows.len() >= 100_003 && shows(rows, "late") && shows(rows, "middle")
    });
    assert_eq!(front.rows.len(), 100_003);
    let at: Vec<i64> = front
        .rows
        .iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } => Some(line.id.at),
            Row::Marker { .. } => None,
        })
        .collect();
    assert!(at.is_sorted());

    front.send(Command::Show {
        session,
        view: 2,
        filter: everything(),
    });
    front.send(Command::Change(Change::RemoveSource(SourceId(2))));
    front.wait("the new view", |u, _| {
        matches!(u, Update::Rows { view: 2, .. })
    });
    front.until_rows("only what stayed", |rows| rows.len() == 100_001);
    assert!(!shows(&front.rows, "removed") && !shows(&front.rows, "middle"));
}

#[test]
fn a_level_change_counts_again_without_reading_again() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 WARN careful\n2 INFO fine\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("both", |rows| rows.len() == 2);
    let levels: Vec<Level> = LevelSet::default()
        .iter()
        .filter(|level| !level.name.eq_ignore_ascii_case("info"))
        .cloned()
        .collect();
    let levels = LevelSet::new(levels).unwrap();
    front.send(Command::Change(Change::SetLevels(UNMAPPED, levels)));
    let update = front.wait("new counts", |u, _| matches!(u, Update::Rows { .. }));
    let Update::Rows { counts, .. } = update else {
        unreachable!()
    };
    let counted: Vec<(&str, usize)> = counts
        .levels
        .iter()
        .map(|(level, count)| (level.name.as_str(), *count))
        .collect();
    assert!(
        counted
            .iter()
            .all(|(name, _)| !name.eq_ignore_ascii_case("info"))
    );
    assert!(
        counted
            .iter()
            .any(|(name, count)| name.eq_ignore_ascii_case("warn") && *count == 1)
    );
    thread::sleep(Duration::from_millis(300));
    while let Some(update) = front.take() {
        assert!(
            !matches!(update, Update::Status { .. } | Update::Ready(_)),
            "read again: {update:?}"
        );
    }
}

#[test]
fn a_pattern_change_reads_again_only_the_sources_that_use_it() {
    let files = TestFiles::default();
    files.append("/l/fits.log", "1 INFO fits the test format\n");
    files.append("/l/odd.log", "[main] disk is filling\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/fits.log"]);
    front.add(&["/l/odd.log"]);
    front.send(Command::Change(Change::SetFormat(
        SourceId(1),
        "Test".into(),
    )));
    front.send(Command::Change(Change::SetFormat(
        SourceId(2),
        "Custom".into(),
    )));
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("both", |rows| rows.len() == 2);
    front.send(Command::Change(Change::SetPattern(
        UNMAPPED,
        r"^\[(?<logger>\w+)\] (?<message>.*)$".into(),
    )));
    front.until_rows("the new reading", |rows| shows(rows, "disk is filling"));
    thread::sleep(Duration::from_millis(300));
    while let Some(update) = front.take() {
        front.seen.push(update);
    }
    let change = front
        .seen
        .iter()
        .position(|u| {
            matches!(u, Update::Workspace(w)
                if w.project(UNMAPPED).is_some_and(|p| p.pattern.contains("logger")))
        })
        .unwrap();
    let read_again: Vec<SourceId> = front.seen[change..]
        .iter()
        .filter_map(|u| match u {
            Update::Status {
                source,
                status: Status::Loading,
                ..
            } => Some(*source),
            _ => None,
        })
        .collect();
    assert_eq!(read_again, [SourceId(2)]);
    assert!(shows(&front.rows, "fits the test format"));
}

#[test]
fn a_window_that_stops_listening_pauses_reading_but_not_commands() {
    let files = TestFiles::default();
    let mut text = String::new();
    for n in 0..200_000 {
        text.push_str(&format!("{n} INFO line number {n}\n"));
    }
    files.append("/l/big.log", &text);
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/big.log"], Load::Everything);
    front.send(Command::Open {
        request: 1,
        project: UNMAPPED,
        sources: None,
        stream: false,
    });
    for _ in 0..200 {
        front.send(Command::ListServers);
    }
    thread::sleep(Duration::from_millis(700));
    assert_eq!(front.engine.updates.len(), 64);
    let read = files.bytes_read();
    assert!(read < text.len() as u64 / 2, "{read} of {}", text.len());
    thread::sleep(Duration::from_millis(300));
    assert_eq!(files.bytes_read(), read);

    front.wait("ready", |u, _| matches!(u, Update::Ready(_)));
    let listed = front
        .seen
        .iter()
        .filter(|u| matches!(u, Update::Servers(_)))
        .count();
    assert_eq!(listed, 200);
    assert!(files.bytes_read() >= text.len() as u64);
}

#[test]
fn a_window_that_stops_listening_also_pauses_reading_a_large_file_in_parts() {
    let files = TestFiles::default();
    let mut text = String::new();
    for n in 0..800_000 {
        text.push_str(&format!("{n} INFO line number {n}\n"));
    }
    files.append("/l/big.log", &text);
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/big.log"], Load::Everything);
    front.send(Command::Open {
        request: 1,
        project: UNMAPPED,
        sources: None,
        stream: false,
    });
    for _ in 0..200 {
        front.send(Command::ListServers);
    }
    thread::sleep(Duration::from_millis(1500));
    let read = files.bytes_read();
    assert!(read < text.len() as u64 * 3 / 4, "{read} of {}", text.len());
    thread::sleep(Duration::from_millis(300));
    assert_eq!(files.bytes_read(), read);

    front.wait("ready", |u, _| matches!(u, Update::Ready(_)));
    assert!(files.bytes_read() >= text.len() as u64);
}

#[test]
fn a_tried_line_uses_the_roles_of_the_project() {
    let (mut front, _) = stage(&TestFiles::default());
    front.send(Command::Change(Change::SetRole(
        UNMAPPED,
        FieldKey {
            format: "Test".into(),
            field: "gateway".into(),
        },
        FieldRole::Message,
    )));
    front.send(Command::TryLine {
        request: 7,
        project: UNMAPPED,
        format: "Test".into(),
        line: "1 INFO hello gateway=north".into(),
    });
    let update = front.wait("a sample", |u, _| matches!(u, Update::Sample { .. }));
    let Update::Sample {
        sample: Sample::Fits(parsed),
        ..
    } = update
    else {
        panic!("{update:?}");
    };
    let gateway = parsed.fields.iter().find(|field| field.name == "gateway");
    assert_eq!(gateway.map(|field| field.role), Some(FieldRole::Message));
}
