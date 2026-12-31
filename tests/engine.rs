mod common;

use std::{
    collections::HashSet,
    sync::atomic::Ordering,
    thread,
    time::{Duration, Instant},
};

use common::{Front, filter, question, stage, text};
use pulse_core::{
    Answer, CUSTOM_PATTERN, Change, Filter, LineId, Load, Location, ProjectId, Row, Sample, Secret,
    SessionId, SignIn, SourceId, Status, UNMAPPED, Workspace,
};
use pulse_engine::{
    Command, ReadOnly, Update, everything,
    testing::{TestFiles, TestKeeper, TestServers, parts},
};

#[test]
fn sources_are_merged_by_time_searched_and_paged() {
    let files = TestFiles::default();
    files.append("/l/a.log.1", "1000 INFO one gateway=north\n");
    files.append("/l/a.log", "4000 ERROR four gateway=south\n  at frame\n");
    files.append("/l/b.log", "2000 WARN two\n5000 INFO five\n");
    files.append("/l/c.log", "3000 INFO three\n6000 INFO six");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log", "/l/b.log", "/l/c.log"]);
    front.open(UNMAPPED, false);
    let overview = front
        .seen
        .iter()
        .rev()
        .find_map(|u| match u {
            Update::Overview { overview, .. } => Some(overview.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(overview.span, Some((1000, 6000)));
    assert_eq!(overview.sources.len(), 3);
    assert_eq!(overview.sources[0].format.as_deref(), Some("Test"));
    assert_eq!(overview.sources[0].misfits, 1);
    assert_eq!(overview.sources[0].files.len(), 2);

    front.show(everything());
    front.until_rows("all lines", |rows| rows.len() == 7);
    assert_eq!(
        front.messages(),
        ["one", "two", "three", "four", "  at frame", "five", "six"]
    );

    front.show(filter("gateway=south"));
    assert_eq!(front.messages(), ["four"]);
    front.show(Filter {
        only_matches: true,
        ..filter("f")
    });
    assert_eq!(front.messages(), ["four", "  at frame", "five"]);

    front.send(Command::Fetch {
        session: front.session,
        request: 7,
        filter: filter("level=info"),
        from: None,
        before: 0,
        after: 2,
    });
    let Update::Page {
        lines,
        total,
        next,
        counts,
        ..
    } = front.wait("a page", |u, _| {
        matches!(u, Update::Page { request: 7, .. })
    })
    else {
        unreachable!()
    };
    assert_eq!(
        lines.iter().map(|l| text(l)).collect::<Vec<_>>(),
        ["one", "three"]
    );
    assert_eq!(total, 4);
    assert_eq!(counts.levels.iter().map(|l| l.1).sum::<usize>(), 4);
    front.send(Command::Fetch {
        session: front.session,
        request: 8,
        filter: filter("level=info"),
        from: next,
        before: 1,
        after: 5,
    });
    let Update::Page { lines, next, .. } = front.wait("a page", |u, _| {
        matches!(u, Update::Page { request: 8, .. })
    }) else {
        unreachable!()
    };
    assert_eq!(
        lines.iter().map(|l| text(l)).collect::<Vec<_>>(),
        ["three", "five", "six"]
    );
    assert_eq!(next, None);
    assert!(front.engine.stop(Duration::from_secs(1)));
}

fn copy(front: &mut Front, spans: &[(LineId, LineId)], left_out: &[LineId]) -> (String, usize) {
    front.send(Command::Copy {
        session: front.session,
        spans: spans.to_vec(),
        left_out: left_out.to_vec(),
    });
    let update = front.wait("a copy", |u, _| matches!(u, Update::Copied { .. }));
    let Update::Copied {
        text, lines, total, ..
    } = update
    else {
        unreachable!()
    };
    assert_eq!(lines, total);
    (text, lines)
}

#[test]
fn picked_lines_are_copied_as_their_messages_one_per_line() {
    let files = TestFiles::default();
    files.append(
        "/l/a.log",
        "1000 INFO one\n2000 ERROR two\n  at frame\n3000 INFO three\n4000 INFO four\n",
    );
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("all lines", |rows| rows.len() == 5);
    let ids: Vec<LineId> = front
        .rows
        .iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } => Some(line.id),
            Row::Marker { .. } => None,
        })
        .collect();
    let (text, lines) = copy(&mut front, &[(ids[1], ids[3])], &[]);
    assert_eq!((text.as_str(), lines), ("two\n  at frame\nthree", 3));
    let spans = [(ids[3], ids[4]), (ids[0], ids[1])];
    let (text, lines) = copy(&mut front, &spans, &[ids[1]]);
    assert_eq!((text.as_str(), lines), ("one\nthree\nfour", 3));
    front.show(filter("level=info"));
    let (text, lines) = copy(&mut front, &[(ids[0], ids[4])], &[ids[3]]);
    assert_eq!((text.as_str(), lines), ("one\nfour", 2));
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn following_loses_and_repeats_nothing_through_rotations() {
    follow_through_rotations(TestFiles::default());
}

#[test]
fn following_also_works_when_files_have_no_identity() {
    let files = TestFiles::default();
    files.without_identities();
    follow_through_rotations(files);
}

fn follow_through_rotations(files: TestFiles) {
    follow_through(
        files,
        |files| files.rotate("/l/app.log", 9),
        "became app.log.1",
    );
}

#[test]
fn following_works_with_rotations_numbered_from_zero() {
    follow_through(
        TestFiles::default(),
        |files| files.rotate_from_zero("/l/app.log", 9, ""),
        "became app.log.0",
    );
}

#[test]
fn following_works_when_the_rotated_file_is_compressed_at_once() {
    follow_through(
        TestFiles::default(),
        |files| files.rotate_from_zero("/l/app.log", 9, ".gz"),
        "became app.log.0.gz",
    );
}

#[test]
fn files_numbered_from_zero_open_in_order_with_the_live_one_last() {
    let files = TestFiles::default();
    files.append("/l/app.log", "1 INFO one\n");
    files.rotate_from_zero("/l/app.log", 9, "");
    files.append("/l/app.log", "2 INFO two\n");
    files.rotate_from_zero("/l/app.log", 9, "");
    files.append("/l/app.log", "3 INFO three\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/app.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("three lines", |rows| rows.len() == 3);
    assert_eq!(front.messages(), ["one", "two", "three"]);
    files.append("/l/app.log", "4 INFO four\n");
    front.until_rows("the new line", |rows| rows.len() == 4);
    assert_eq!(front.messages(), ["one", "two", "three", "four"]);
    assert!(front.engine.stop(Duration::from_secs(1)));
}

fn follow_through(files: TestFiles, rotate: fn(&TestFiles), marker: &str) {
    files.append("/l/app.log", "1 INFO n0\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/app.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    let writer = {
        let files = files.clone();
        thread::spawn(move || {
            for n in 1..3000 {
                let line = format!("{} INFO n{n}\n", n + 1);
                let (start, end) = line.split_at(line.len() / 2);
                files.append("/l/app.log", start);
                files.append("/l/app.log", end);
                if n % 7 == 0 {
                    thread::sleep(Duration::from_millis(1));
                }
                if n % 500 == 0 {
                    thread::sleep(Duration::from_millis(30));
                    rotate(&files);
                }
            }
        })
    };
    let lines = |rows: &[Row]| {
        rows.iter()
            .filter(|row| matches!(row, Row::Line { .. }))
            .count()
    };
    front.until_rows("every line", |rows| lines(rows) >= 3000);
    writer.join().unwrap();
    thread::sleep(Duration::from_millis(100));
    while front.take().is_some() {}
    let found: Vec<String> = front
        .rows
        .iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } => Some(line.message.to_string()),
            Row::Marker { .. } => None,
        })
        .collect();
    let expected: Vec<String> = (0..3000).map(|n| format!("n{n}")).collect();
    assert_eq!(found, expected);
    assert!(front.messages().iter().any(|m| m.contains(marker)));
}

#[test]
fn an_unfinished_line_is_shown_and_then_completed() {
    let files = TestFiles::default();
    files.append("/l/app.log", "1 INFO whole\n2 INFO ha");
    let (mut front, _) = stage(&files);
    front.add(&["/l/app.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the half line", |rows| rows.len() == 2);
    assert_eq!(front.messages(), ["whole", "ha"]);
    files.append("/l/app.log", "lf\n3 INFO next\n");
    front.until_rows("the rest", |rows| rows.len() == 3);
    assert_eq!(front.messages(), ["whole", "half", "next"]);
    files.truncate("/l/app.log");
    files.append("/l/app.log", "4 INFO new\n");
    front.until_rows("after truncation", |rows| rows.len() == 5);
    assert_eq!(
        front.messages(),
        ["whole", "half", "next", "app.log was truncated", "new"]
    );
}

#[test]
fn earlier_lines_are_added_on_request() {
    let files = TestFiles::default();
    for n in 0..30 {
        files.append("/l/a.log.1", &format!("{n} INFO n{n}\n"));
    }
    for n in 30..50 {
        files.append("/l/a.log", &format!("{n} INFO n{n}\n"));
    }
    let keeper = TestKeeper::default();
    {
        let mut workspace = Workspace::default();
        workspace.settle();
        workspace
            .add_source(
                UNMAPPED,
                Location::ThisComputer,
                "/l",
                "a.log",
                Load::LastLines(5),
            )
            .unwrap();
        *keeper.workspace.lock().unwrap() = workspace;
    }
    let mut front = Front::start(parts(&files, &TestServers::default(), &keeper));
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("the last five", |rows| rows.len() == 5);
    assert_eq!(front.messages()[0], "n45");
    front.show(filter("level=info"));
    front.send(Command::LoadEarlier(front.session));
    let update = front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
    let Update::Earlier { counts, .. } = update else {
        unreachable!()
    };
    assert!(
        front
            .seen
            .iter()
            .any(|u| matches!(u, Update::LoadingEarlier { loading: true, .. }))
    );
    front.wait("loaded", |u, _| {
        matches!(u, Update::LoadingEarlier { loading: false, .. })
    });
    let levels: usize = counts.levels.iter().map(|level| level.1).sum();
    assert_eq!(levels, 50);
    let expected: Vec<String> = (0..50).map(|n| format!("n{n}")).collect();
    assert_eq!(front.messages(), expected);
}

#[test]
fn only_lines_picked_up_while_following_count_as_new() {
    let files = TestFiles::default();
    for n in 0..50 {
        files.append("/l/a.log", &format!("{n} INFO n{n}\n"));
    }
    let keeper = TestKeeper::default();
    {
        let mut workspace = Workspace::default();
        workspace.settle();
        workspace
            .add_source(
                UNMAPPED,
                Location::ThisComputer,
                "/l",
                "a.log",
                Load::LastLines(5),
            )
            .unwrap();
        *keeper.workspace.lock().unwrap() = workspace;
    }
    let mut front = Front::start(parts(&files, &TestServers::default(), &keeper));
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the last five", |rows| rows.len() == 5);
    front.send(Command::LoadEarlier(front.session));
    front.until_rows("all fifty", |rows| rows.len() == 50);
    assert!(
        front
            .seen
            .iter()
            .all(|u| !matches!(u, Update::Overview { overview, .. } if overview.arrived != 0))
    );
    files.append("/l/a.log", "50 INFO n50\n");
    front.wait(
        "one new line",
        |u, _| matches!(u, Update::Overview { overview, .. } if overview.arrived == 1),
    );
}

fn server_stage(password: &str) -> (Front, TestServers) {
    let mut servers = TestServers {
        password: password.into(),
        ..Default::default()
    };
    servers.known = vec![TestServers::server("prod", SignIn::Password)];
    servers.files.append("/var/log/app.log", "1 INFO remote\n");
    let keeper = TestKeeper::default();
    let front = Front::start(parts(&TestFiles::default(), &servers, &keeper));
    front.send(Command::Browse {
        location: Location::Server("prod".into()),
        folder: "/var/log".into(),
    });
    (front, servers)
}

#[test]
fn a_server_asks_then_reads_and_reconnects() {
    let (mut front, servers) = server_stage("open sesame");
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Trust,
    });
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Secret(Secret::new("open sesame".into())),
    });
    let update = front.wait("files", |u, _| matches!(u, Update::Folder { .. }));
    let Update::Folder { sets, .. } = update else {
        unreachable!()
    };
    front.send(Command::AddRemote {
        project: UNMAPPED,
        location: Location::Server("prod".into()),
        sets,
        load: Load::Everything,
    });
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the remote line", |rows| rows.len() == 1);

    servers.files.set_down(true);
    front.wait("a retry", |u, _| {
        matches!(
            u,
            Update::Status {
                status: Status::Retrying { .. },
                ..
            }
        )
    });
    servers
        .files
        .append("/var/log/app.log", "2 INFO while away\n");
    servers.files.rotate("/var/log/app.log", 3);
    servers.files.append("/var/log/app.log", "3 INFO after\n");
    servers.files.set_down(false);
    front.send(Command::TryNow {
        session: front.session,
        source: SourceId(1),
    });
    let mut answered = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while front.rows.len() < 4 && Instant::now() < deadline {
        if let Some(Update::Question { id, question }) = front.take() {
            let answer = match question {
                pulse_core::Question::TrustServer { .. } => Answer::Trust,
                _ => Answer::Secret(Secret::new("open sesame".into())),
            };
            answered.insert(id);
            front.send(Command::Answer {
                question: id,
                answer,
            });
        }
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(
        front.messages(),
        ["remote", "while away", "app.log became app.log.1", "after"]
    );
    assert!(servers.connections.load(Ordering::Relaxed) >= 2);
}

#[test]
fn a_cancelled_question_ends_the_attempt() {
    let (mut front, _) = server_stage("x");
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Cancel,
    });
    front.wait("a problem", |u, _| matches!(u, Update::Problem { .. }));
}

#[test]
fn stopping_while_a_question_waits_leaves_no_thread() {
    let (mut front, _) = server_stage("x");
    question(&mut front);
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn stopping_while_loading_is_quick() {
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
        stream: true,
    });
    front.wait("opened", |u, _| matches!(u, Update::Opened { .. }));
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn changes_are_saved_and_can_be_undone() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO one\n");
    let (mut front, keeper) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("the line", |rows| rows.len() == 1);
    front.send(Command::Change(Change::RemoveSource(SourceId(1))));
    front.until_rows("nothing", <[Row]>::is_empty);
    front.send(Command::Undo);
    front.until_rows("the line again", |rows| rows.len() == 1);
    front.send(Command::Change(Change::DeleteProject(UNMAPPED)));
    front.wait("a refusal", |u, _| matches!(u, Update::Problem { .. }));
    let saved = keeper.saves.clone();
    assert!(front.engine.stop(Duration::from_secs(1)));
    assert!(saved.load(Ordering::Relaxed) >= 1);
    assert_eq!(keeper.workspace.lock().unwrap().sources.len(), 1);
}

#[test]
fn a_read_only_front_end_never_saves() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO one\n");
    let keeper = TestKeeper::default();
    let mut parts = parts(&files, &TestServers::default(), &keeper);
    parts.keeper = Box::new(ReadOnly(Box::new(keeper.clone())));
    let mut front = Front::start(parts);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.send(Command::Fetch {
        session: front.session,
        request: 2,
        filter: everything(),
        from: None,
        before: 10,
        after: 0,
    });
    let update = front.wait("a page", |u, _| matches!(u, Update::Page { .. }));
    let Update::Page { lines, .. } = update else {
        unreachable!()
    };
    assert_eq!(lines.len(), 1);
    let ids: HashSet<LineId> = lines.iter().map(|l| l.id).collect();
    assert_eq!(ids.len(), 1);
    assert!(front.engine.stop(Duration::from_secs(1)));
    assert_eq!(keeper.saves.load(Ordering::Relaxed), 0);
}

#[test]
fn an_empty_file_gets_its_format_from_the_first_lines() {
    let files = TestFiles::default();
    files.append("/l/a.log", "");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    files.append("/l/a.log", "1 ERROR late start\n");
    front.until_rows("the line", |rows| rows.len() == 1);
    assert_eq!(front.messages(), ["late start"]);
}

#[test]
fn a_server_that_is_down_does_not_hold_up_the_session() {
    let (mut front, servers) = server_stage("x");
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Cancel,
    });
    front.wait("a problem", |u, _| matches!(u, Update::Problem { .. }));
    servers.files.set_down(true);
    front.send(Command::AddRemote {
        project: UNMAPPED,
        location: Location::Server("prod".into()),
        sets: vec![pulse_core::FileSet {
            name: "app.log".into(),
            format: None,
            covers: None,
            files: Vec::new(),
        }],
        load: Load::Everything,
    });
    front.open(UNMAPPED, true);
    front.send(Command::LoadEarlier(front.session));
    front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn view_numbers_may_start_again() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO one\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.view = 100;
    front.show(everything());
    front.view = 0;
    front.show(filter("one"));
    assert_eq!(front.messages(), ["one"]);
}

#[test]
fn only_recent_lines_are_loaded_when_asked_by_time() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let files = TestFiles::default();
    for n in 0..5000 {
        files.append(
            "/l/a.log",
            &format!("{} INFO old{n}\n", now - 3_600_000 + n),
        );
    }
    files.append("/l/a.log", &format!("{now} INFO recent\n"));
    let (mut front, _) = stage(&files);
    front.send(Command::AddFiles {
        project: UNMAPPED,
        paths: vec!["/l/a.log".into()],
        load: Load::Last(60_000),
    });
    front.open(UNMAPPED, false);
    front.show(everything());
    assert_eq!(front.messages(), ["recent"]);
    front.send(Command::LoadEarlier(front.session));
    front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
    assert_eq!(front.rows.len(), 5001);
}

#[test]
fn following_can_be_paused_and_resumed() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO one\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    let session = front.session;
    let follow = |on| Command::Follow {
        session,
        source: SourceId(1),
        on,
    };
    front.send(follow(false));
    front.wait("stopped", |u, _| {
        matches!(
            u,
            Update::Status {
                status: Status::Stopped,
                ..
            }
        )
    });
    files.append("/l/a.log", "2 INFO two\n");
    thread::sleep(Duration::from_millis(100));
    while front.take().is_some() {}
    assert_eq!(front.messages(), ["one"]);
    front.send(follow(true));
    front.until_rows("the new line", |rows| rows.len() == 2);
}

#[test]
fn changing_the_pattern_reads_the_source_again() {
    let files = TestFiles::default();
    files.append(
        "/l/a.log",
        "2026-12-24 10:00:00 [main] WARN disk is filling\n",
    );
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, false);
    front.show(everything());
    assert_eq!(front.messages(), ["disk is filling"]);
    let line = "2026-12-24 10:00:00 [main] WARN disk is filling";
    let sample = |front: &mut Front, request| {
        front.send(Command::TryLine {
            request,
            project: UNMAPPED,
            format: CUSTOM_PATTERN.into(),
            line: line.into(),
        });
        match front.wait("a sample", |u, _| matches!(u, Update::Sample { .. })) {
            Update::Sample { sample, .. } => sample,
            _ => unreachable!(),
        }
    };
    assert!(matches!(sample(&mut front, 1), Sample::Fits(_)));
    front.send(Command::Change(Change::SetPattern(
        UNMAPPED,
        r"^(?<time>\S+ \S+) (?<message>.*)$".into(),
    )));
    front.until_rows(
        "the new reading",
        |rows| matches!(rows, [Row::Line { line, .. }] if line.message.starts_with("[main]")),
    );
    front.send(Command::Change(Change::SetPattern(UNMAPPED, "(".into())));
    assert!(matches!(sample(&mut front, 2), Sample::BrokenPattern(_)));
}

fn second_project(front: &mut Front, name: &str, path: &str) -> ProjectId {
    front.send(Command::Change(Change::CreateProject(name.into())));
    let update = front.wait(
        "the project",
        |u, _| matches!(u, Update::Workspace(w) if w.projects.iter().any(|p| p.name == name)),
    );
    let Update::Workspace(workspace) = update else {
        unreachable!()
    };
    let project = workspace.projects[0].id;
    front.send(Command::AddFiles {
        project,
        paths: vec![path.into()],
        load: Load::default(),
    });
    project
}

#[test]
fn several_projects_stay_open_side_by_side() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1 INFO a1\n2 ERROR a2\n");
    files.append("/l/b.log", "1 INFO b1\n");
    let (mut front, _) = stage(&files);
    front.add(&["/l/a.log"]);
    let project = second_project(&mut front, "Second", "/l/b.log");
    let first = front.open(UNMAPPED, true);
    let second = front.open(project, true);
    assert_ne!(first, second);
    let show = |session, view, filter| Command::Show {
        session,
        view,
        filter,
    };
    front.send(show(first, 1, filter("level=error")));
    front.send(show(second, 2, everything()));
    front.wait(
        "both views",
        |u, _| matches!(u, Update::Rows { session, .. } if *session == second),
    );
    front.focus(first);
    assert_eq!(front.messages(), ["a2"]);
    front.focus(second);
    assert_eq!(front.messages(), ["b1"]);

    files.append("/l/a.log", "3 ERROR a3\n");
    files.append("/l/b.log", "3 INFO b3\n");
    front.until_rows("b follows", |rows| rows.len() == 2);
    front.focus(first);
    front.until_rows("a follows", |rows| rows.len() == 2);

    front.send(Command::Close(second));
    files.append("/l/a.log", "4 ERROR a4\n");
    front.until_rows("a carries on", |rows| rows.len() == 3);
    assert_eq!(front.messages(), ["a2", "a3", "a4"]);
    assert!(front.engine.stop(Duration::from_secs(1)));
}

fn two_server_projects() -> (Front, TestServers, ProjectId) {
    let (mut front, servers) = server_stage("x");
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Cancel,
    });
    front.wait("a problem", |u, _| matches!(u, Update::Problem { .. }));
    servers.files.append("/var/log/other.log", "1 INFO other\n");
    front.send(Command::Change(Change::CreateProject("Second".into())));
    let update = front.wait(
        "the project",
        |u, _| matches!(u, Update::Workspace(w) if w.projects.len() == 2),
    );
    let Update::Workspace(workspace) = update else {
        unreachable!()
    };
    let project = workspace.projects[0].id;
    for (project, name) in [(UNMAPPED, "app.log"), (project, "other.log")] {
        front.send(Command::AddRemote {
            project,
            location: Location::Server("prod".into()),
            sets: vec![pulse_core::FileSet {
                name: name.into(),
                format: None,
                covers: None,
                files: vec![pulse_core::FileInfo {
                    name: name.into(),
                    path: format!("/var/log/{name}"),
                    size: 0,
                    modified: None,
                    identity: None,
                    can_read: true,
                }],
            }],
            load: Load::Everything,
        });
    }
    (front, servers, project)
}

fn opened(front: &mut Front, project: ProjectId) -> SessionId {
    front.send(Command::Open {
        request: 9,
        project,
        sources: None,
        stream: true,
    });
    match front.wait("opened", |u, _| matches!(u, Update::Opened { .. })) {
        Update::Opened { session, .. } => session,
        _ => unreachable!(),
    }
}

#[test]
fn closing_a_project_withdraws_a_question_only_if_nobody_else_needs_it() {
    let (mut front, _, project) = two_server_projects();
    let first = opened(&mut front, UNMAPPED);
    let id = question(&mut front);
    let second = opened(&mut front, project);
    front.send(Command::Close(first));
    thread::sleep(Duration::from_millis(50));
    while let Some(update) = front.take() {
        assert!(!matches!(update, Update::Withdrawn(_)), "{update:?}");
    }
    front.send(Command::Close(second));
    front.wait(
        "withdrawn",
        |u, _| matches!(u, Update::Withdrawn(w) if *w == id),
    );
    assert!(front.engine.stop(Duration::from_secs(1)));
}

#[test]
fn one_cancel_is_enough_for_two_projects_on_one_server() {
    let (mut front, _, project) = two_server_projects();
    let first = opened(&mut front, UNMAPPED);
    let id = question(&mut front);
    let second = opened(&mut front, project);
    thread::sleep(Duration::from_millis(100));
    front.send(Command::Answer {
        question: id,
        answer: Answer::Cancel,
    });
    let mut ready = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while ready.len() < 2 && Instant::now() < deadline {
        match front.take() {
            Some(Update::Ready(session)) => {
                ready.insert(session);
            }
            Some(Update::Question { .. }) => panic!("asked again"),
            _ => thread::sleep(Duration::from_millis(2)),
        }
    }
    assert_eq!(ready, HashSet::from([first, second]));
}

#[test]
fn a_long_stack_trace_does_not_hide_the_format() {
    let files = TestFiles::default();
    files.append(
        "/l/app.log",
        "1 ERROR boom\n  at a\n  at b\n\tat c\n\tat d\n2 INFO after\n",
    );
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/app.log"], Load::Everything);
    front.open(UNMAPPED, true);
    front.show(everything());
    let messages = front.messages();
    assert_eq!(messages[0], "boom");
    assert_eq!(messages.last(), Some(&"after"));
    assert_eq!(messages.len(), 6);
}

#[test]
fn servers_you_add_are_kept_until_you_forget_them() {
    let added = TestServers::server("db", SignIn::Agent);
    let configured = TestServers::server("web", SignIn::Agent);
    let servers = TestServers {
        trusted: true,
        known: vec![configured.clone()],
        ..TestServers::default()
    };
    let keeper = TestKeeper::default();
    let files = TestFiles::default();
    let mut front = Front::start(parts(&files, &servers, &keeper));
    front.send(Command::Connect(configured.clone()));
    front.send(Command::Connect(added.clone()));
    front.wait(
        "the saved server",
        |update, _| matches!(update, Update::Workspace(w) if w.servers == [added.clone()]),
    );
    assert!(front.engine.stop(Duration::from_secs(5)));

    let mut front = Front::start(parts(&files, &servers, &keeper));
    front.send(Command::ListServers);
    front.wait(
        "both servers",
        |update, _| matches!(update, Update::Servers(all) if *all == [configured.clone(), added.clone()]),
    );
    front.send(Command::Change(Change::ForgetServer("db".into())));
    front.send(Command::ListServers);
    front.wait(
        "one server",
        |update, _| matches!(update, Update::Servers(all) if *all == [configured.clone()]),
    );
}

#[test]
fn what_another_program_saves_is_picked_up() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1000 INFO mine\n");
    files.append("/l/b.log", "2000 INFO theirs\n");
    let (mut front, keeper) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("my line", |rows| rows.len() == 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    while keeper.saves.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }

    let mut outside = keeper.workspace.lock().unwrap().clone();
    outside
        .add_source(
            UNMAPPED,
            pulse_core::Location::ThisComputer,
            "/l",
            "b.log",
            Load::Everything,
        )
        .unwrap();
    *keeper.workspace.lock().unwrap() = outside;
    keeper.outside.store(true, Ordering::Relaxed);

    front.until_rows("their line", |rows| rows.len() == 2);
    assert_eq!(front.messages(), ["mine", "theirs"]);
}

fn saved_until(keeper: &TestKeeper, what: &str, done: impl Fn(&Workspace) -> bool) -> Workspace {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let held = keeper.workspace.lock().unwrap().clone();
        if done(&held) {
            return held;
        }
        assert!(Instant::now() < deadline, "never saved {what}: {held:#?}");
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn project_and_source_details_are_recorded() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1000 INFO one\n");
    let (mut front, keeper) = stage(&files);
    front.send(Command::Change(Change::CreateProject("Launch".into())));
    let made = saved_until(&keeper, "the project", |w| {
        w.projects.iter().any(|p| p.name == "Launch")
    });
    let launch = made.projects[0].id;
    assert!(made.projects[0].created.is_some());
    assert_eq!(made.projects[0].opened, None);

    front.send(Command::AddFiles {
        project: launch,
        paths: vec!["/l/a.log".into()],
        load: Load::Everything,
    });
    let session = front.open(launch, true);
    let reached = saved_until(&keeper, "the connection", |w| {
        w.sources
            .iter()
            .any(|s| s.connected.is_some() && s.read_as.is_some())
    });
    assert!(reached.project(launch).unwrap().opened >= made.projects[0].created);
    assert_eq!(reached.sources[0].read_as.as_deref(), Some("Test"));
    assert_eq!(reached.sources[0].format, None);
    let first = reached.last_connected(launch).unwrap();

    thread::sleep(Duration::from_millis(20));
    front.send(Command::Close(session));
    let closed = saved_until(&keeper, "the closing time", |w| {
        w.last_connected(launch) > Some(first)
    });

    front.send(Command::Change(Change::RemoveSource(closed.sources[0].id)));
    saved_until(&keeper, "the removal", |w| w.sources.is_empty());
    front.send(Command::Undo);
    let back = saved_until(&keeper, "the undo", |w| w.sources.len() == 1);
    assert_eq!(back.sources, closed.sources);
    assert_eq!(back.projects, closed.projects);

    front.send(Command::Change(Change::DuplicateProject(launch)));
    let copied = saved_until(&keeper, "the copy", |w| w.sources.len() == 2);
    let copy = &copied.projects[0];
    assert!(copy.created.is_some() && copy.opened.is_none());
    assert_eq!(copied.last_connected(copy.id), None);
}

#[test]
fn stopping_records_when_followed_sources_were_last_connected() {
    let files = TestFiles::default();
    files.append("/l/a.log", "1000 INFO one\n");
    let (mut front, keeper) = stage(&files);
    front.add(&["/l/a.log"]);
    front.open(UNMAPPED, true);
    let reached = saved_until(&keeper, "the connection", |w| {
        w.sources.iter().any(|s| s.connected.is_some())
    });
    let first = reached.sources[0].connected;
    thread::sleep(Duration::from_millis(20));
    assert!(front.engine.stop(Duration::from_secs(5)));
    assert!(keeper.workspace.lock().unwrap().sources[0].connected > first);
}

fn entries(count: u64) -> String {
    (0..count)
        .map(|n| format!("{n} DEBUG step{n}\n  first of {n}\n  second of {n}\n"))
        .collect()
}

fn kept(front: &Front) -> Vec<(Option<pulse_core::Severity>, i64, String)> {
    front
        .rows
        .iter()
        .map(|row| match row {
            Row::Line { line, .. } => (line.severity.clone(), line.id.at, line.message.to_string()),
            Row::Marker { .. } => unreachable!(),
        })
        .collect()
}

fn load_the_rest(front: &mut Front) {
    loop {
        let before = front.rows.len();
        front.send(Command::LoadEarlier(front.session));
        front.wait("earlier", |u, _| {
            matches!(u, Update::LoadingEarlier { loading: false, .. })
        });
        if front.rows.len() == before {
            break;
        }
    }
}

#[test]
fn lines_loaded_in_pieces_stay_with_the_entry_they_belong_to() {
    let files = TestFiles::default();
    files.append("/l/a.log", &entries(8_000));

    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/a.log"], Load::Everything);
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("the whole log", |rows| rows.len() == 24_000);
    let whole = kept(&front);
    assert!(whole.iter().all(|line| line.0.is_some()));

    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/a.log"], Load::LastLines(10));
    front.open(UNMAPPED, false);
    front.show(everything());
    front.until_rows("the newest entries", |rows| rows.len() >= 10);
    assert_eq!(kept(&front), whole[whole.len() - 12..]);
    load_the_rest(&mut front);
    assert_eq!(kept(&front), whole);
}

#[test]
fn a_followed_entry_keeps_growing_after_earlier_lines_are_loaded() {
    let files = TestFiles::default();
    files.append("/l/a.log", &entries(20));
    let (mut front, _) = stage(&files);
    front.add_loading(&["/l/a.log"], Load::LastLines(6));
    front.open(UNMAPPED, true);
    front.show(everything());
    front.until_rows("the newest entries", |rows| rows.len() == 6);
    load_the_rest(&mut front);
    let newest = kept(&front).pop().unwrap();
    files.append("/l/a.log", "  third of 19\n");
    front.until_rows("the new line", |rows| rows.len() == 61);
    let added = kept(&front).pop().unwrap();
    assert_eq!(added, (newest.0, newest.1, "  third of 19".to_string()));
}

#[test]
fn an_entry_cut_by_rotation_keeps_its_level_when_loaded_in_pieces() {
    let text = entries(300);
    let cut = text.find("  second of 150").unwrap();
    let deep = text.find("  first of 40").unwrap();
    let files = TestFiles::default();
    files.append("/l/a.log.2", &text[..deep]);
    files.append("/l/a.log.1", &text[deep..cut]);
    files.append("/l/a.log", &text[cut..]);
    let loaded = |load| {
        let (mut front, _) = stage(&files);
        front.add_loading(&["/l/a.log"], load);
        front.open(UNMAPPED, false);
        front.show(everything());
        front.until_rows("the newest lines", |rows| !rows.is_empty());
        front
    };
    let mut whole = loaded(Load::Everything);
    whole.until_rows("the whole log", |rows| rows.len() == 900);
    let whole = kept(&whole);
    assert!(whole.iter().all(|line| line.0.is_some()));

    for newest in [4, 448, 449, 600] {
        let mut front = loaded(Load::LastLines(newest));
        front.until_rows("the newest lines", |rows| rows.len() >= newest);
        assert_eq!(
            kept(&front),
            whole[900 - front.rows.len()..],
            "last {newest}"
        );
        load_the_rest(&mut front);
        assert_eq!(kept(&front), whole, "last {newest}, then the rest");
    }
}
