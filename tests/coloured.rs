mod common;

use std::sync::Arc;

use common::Front;
use pulse_core::{
    DAY, FieldRole, FileInfo, Format, HOUR, Load, MINUTE, Millis, Parsed, ParsedField, Row,
    Severity, UNMAPPED, leading_clock, timestamp,
};
use pulse_engine::{
    Command, Parts, Update, everything,
    testing::{TestFiles, TestKeeper, TestServers, parts},
};

struct TimeOnly;

impl Format for TimeOnly {
    fn name(&self) -> &str {
        "Time only"
    }

    fn parse(&self, line: &str, file: &FileInfo) -> Option<Parsed> {
        let clock = leading_clock(line)?;
        let near = file.modified?;
        let mut at: Millis = near.div_euclid(DAY) * DAY + clock;
        if at > near + HOUR {
            at -= DAY;
        }
        let (_, rest) = line.split_once("] · ")?;
        let (level, message) = rest.split_once(" ❯ ")?;
        let field = |name: &str, value: &str, role| ParsedField {
            name: name.into(),
            value: value.into(),
            range: 0..0,
            role,
        };
        Some(Parsed {
            at: Some(at),
            fields: vec![
                field("level", level, FieldRole::Level),
                field("message", message, FieldRole::Message),
            ],
        })
    }
}

fn front(files: &TestFiles) -> Front {
    Front::start(Parts {
        formats: vec![Arc::new(TimeOnly)],
        zone: pulse_core::Clock::UTC,
        ..parts(files, &TestServers::default(), &TestKeeper::default())
    })
}

const CLOCKS: [&str; 6] = [
    "22:00:00", "23:30:00", "01:00:00", "12:00:00", "23:59:59", "00:00:01",
];

fn header(clock: &str, level: &str, text: &str) -> String {
    format!(
        "\x1b[2m{clock}\x1b[0m \x1b[2m·\x1b[0m [\x1b[38;5;244mWORKER\x1b[0m] \x1b[2m·\x1b[0m \
         \x1b[1;32m{level}\x1b[0m \x1b[2m❯\x1b[0m {text}\n"
    )
}

fn log() -> TestFiles {
    let files = TestFiles::default();
    let mut text = "📖 [CONFIG] Loading: app.toml\n".repeat(30);
    for (n, clock) in CLOCKS.iter().enumerate() {
        text += &header(clock, "WARN", &format!("step {n}"));
        text += &"SELECT *\nFROM things\n".repeat(20);
    }
    files.append("/l/out.log", &text);
    files.date("/l/out.log", timestamp("2026-12-22T12:00:00Z").unwrap());
    files
}

fn open(files: &TestFiles, load: Load) -> Front {
    let mut front = front(files);
    front.add_loading(&["/l/out.log"], load);
    front.open(UNMAPPED, false);
    front.show(everything());
    front
}

fn steps(front: &Front) -> Vec<(String, i64, Option<Severity>)> {
    front
        .rows
        .iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } if line.message.starts_with("step") => {
                Some((line.message.to_string(), line.id.at, line.severity.clone()))
            }
            _ => None,
        })
        .collect()
}

fn gaps(times: &[(String, i64, Option<Severity>)]) -> Vec<i64> {
    times.windows(2).map(|pair| pair[1].1 - pair[0].1).collect()
}

const GAPS: [i64; 5] = [
    3 * HOUR / 2,
    3 * HOUR / 2,
    11 * HOUR,
    DAY - 12 * HOUR - 1000,
    2000,
];

#[test]
fn coloured_logs_over_several_days_stay_in_order() {
    let front = open(&log(), Load::Everything);
    let found = steps(&front);
    let names: Vec<_> = found.iter().map(|step| step.0.as_str()).collect();
    assert_eq!(
        names,
        ["step 0", "step 1", "step 2", "step 3", "step 4", "step 5"]
    );
    assert_eq!(gaps(&found), GAPS);
    assert!(
        found
            .iter()
            .all(|step| step.2 == Some(Severity::Name("WARN".into())))
    );
    assert!(front.rows.iter().all(|row| match row {
        Row::Line { line, .. } => !line.raw.contains('\x1b'),
        Row::Marker { .. } => true,
    }));
}

#[test]
fn days_stay_right_when_earlier_lines_arrive_later() {
    let whole = steps(&open(&log(), Load::Everything));
    let mut front = open(&log(), Load::LastLines(60));
    let newest = steps(&front);
    assert!(!newest.is_empty() && newest.len() < whole.len());
    assert_eq!(newest, whole[whole.len() - newest.len()..]);
    front.send(Command::LoadEarlier(front.session));
    front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
    assert_eq!(steps(&front), whole);
}

#[test]
fn a_followed_coloured_log_moves_on_to_the_next_day() {
    let files = log();
    let mut front = front(&files);
    front.add(&["/l/out.log"]);
    front.open(UNMAPPED, true);
    front.show(everything());
    let mut write = |clock: &str, at: &str, step: &'static str| {
        files.append("/l/out.log", &header(clock, "ERROR", step));
        files.date("/l/out.log", timestamp(at).unwrap());
        front.until_rows("the new line", |rows| {
            rows.iter()
                .any(|row| matches!(row, Row::Line { line, .. } if &*line.message == step))
        });
    };
    write("23:50:00", "2026-12-22T23:50:00Z", "step 6");
    write("00:30:00", "2026-12-23T00:30:00Z", "step 7");
    let found = steps(&front);
    assert_eq!(
        found.last().unwrap().2,
        Some(Severity::Name("ERROR".into()))
    );
    assert_eq!(gaps(&found)[5..], [DAY - 10 * MINUTE - 1000, 40 * MINUTE]);
}

#[test]
fn copies_that_carry_the_copying_time_do_not_overlap() {
    let files = TestFiles::default();
    for (path, clocks) in [
        ("/l/out.log.1", ["01:00:00", "03:00:00"]),
        ("/l/out.log", ["04:00:00", "05:00:00"]),
    ] {
        for (n, clock) in clocks.iter().enumerate() {
            let step = format!("step {path} {n}");
            files.append(path, &header(clock, "WARN", &step));
        }
        files.date(path, timestamp("2026-12-22T05:00:00Z").unwrap());
    }
    files.append("/l/out.log.2", &header("23:00:00", "WARN", "step oldest"));
    files.date("/l/out.log.2", timestamp("2026-12-22T05:00:00Z").unwrap());
    for load in [Load::Everything, Load::LastLines(3)] {
        let mut front = open(&files, load);
        if load != Load::Everything {
            front.send(Command::LoadEarlier(front.session));
            front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
        }
        let found = steps(&front);
        assert_eq!(found[0].0, "step oldest");
        assert_eq!(gaps(&found), [2 * HOUR, 2 * HOUR, HOUR, HOUR]);
    }
}

#[test]
fn a_coloured_entry_cut_by_rotation_keeps_its_level_and_day() {
    for packed in [false, true] {
        let files = TestFiles::default();
        let older = header("22:00:00", "WARN", "step 0").repeat(8)
            + &header("23:59:59", "ERROR", "step 1")
            + "SELECT *\n";
        let newer = "FROM things\nWHERE done\n".to_string()
            + &header("00:00:01", "WARN", "step 2").repeat(8);
        files.append("/l/out.log.1", &older);
        files.date("/l/out.log.1", timestamp("2026-12-21T23:59:59Z").unwrap());
        files.append("/l/out.log", &newer);
        files.date("/l/out.log", timestamp("2026-12-22T00:00:01Z").unwrap());
        if packed {
            files.rename("/l/out.log.1", "/l/out.log.1.gz");
            files.pack("/l/out.log.1.gz");
        }

        let all = |front: &Front| -> Vec<(String, i64, Option<Severity>)> {
            front
                .rows
                .iter()
                .filter_map(|row| match row {
                    Row::Line { line, .. } => {
                        Some((line.message.to_string(), line.id.at, line.severity.clone()))
                    }
                    Row::Marker { .. } => None,
                })
                .collect()
        };
        let whole = all(&open(&files, Load::Everything));
        assert_eq!(whole.len(), older.lines().count() + newer.lines().count());
        assert!(whole.iter().all(|line| line.2.is_some()), "{whole:?}");
        let cut = whole.len() - newer.lines().count();
        assert_eq!(whole[cut].1, timestamp("2026-12-21T23:59:59Z").unwrap());
        assert_eq!(whole[cut].2, Some(Severity::Name("ERROR".into())));

        let mut front = open(&files, Load::LastLines(newer.lines().count()));
        assert_eq!(all(&front), whole[cut..], "packed {packed}");
        front.send(Command::LoadEarlier(front.session));
        front.wait("earlier", |u, _| matches!(u, Update::Earlier { .. }));
        assert_eq!(all(&front), whole, "packed {packed}");
    }
}
