mod common;

use common::{Front, text};
use pulse_core::{Line, Row, UNMAPPED};
use pulse_engine::{
    Command, Goto, Parts, Update, everything,
    testing::{TestFiles, TestKeeper, TestServers, parts},
};

const PATH: &str = "/l/app.log";

fn numbered(numbers: impl Iterator<Item = usize>) -> String {
    numbers
        .map(|n| {
            let word = if n % 25 == 7 { "needle" } else { "hay" };
            format!("{} INFO {word} {n}\n", 1_000 + n)
        })
        .collect()
}

fn number(line: &Line) -> usize {
    text(line).rsplit(' ').next().unwrap().parse().unwrap()
}

fn shown(rows: &[Row]) -> Vec<usize> {
    rows.iter()
        .filter_map(|row| match row {
            Row::Line { line, .. } => Some(number(line)),
            Row::Marker { .. } => None,
        })
        .collect()
}

fn span(rows: &[Row]) -> (usize, usize) {
    let numbers = shown(rows);
    assert!(numbers.windows(2).all(|pair| pair[0] + 1 == pair[1]));
    (numbers[0], numbers[numbers.len() - 1])
}

fn open(files: &TestFiles) -> Front {
    let mut front = Front::start(Parts {
        window: 100,
        ..parts(files, &TestServers::default(), &TestKeeper::default())
    });
    front.add(&[PATH]);
    front.open(UNMAPPED, true);
    front.show(everything());
    front
}

fn scroll(front: &mut Front, to: Goto) -> (usize, usize) {
    front.send(Command::Scroll {
        session: front.session,
        view: front.view,
        to,
    });
    let update = front.wait("the window to move", |update, _| {
        matches!(update, Update::Rows { .. } | Update::Earlier { .. })
    });
    match update {
        Update::Rows { start, length, .. } | Update::Earlier { start, length, .. } => {
            (start, length)
        }
        _ => unreachable!(),
    }
}

#[test]
fn only_a_window_of_rows_is_sent_and_it_moves_both_ways() {
    let files = TestFiles::default();
    files.append(PATH, &numbered(0..1_000));
    let mut front = open(&files);
    assert_eq!(span(&front.rows), (900, 999));

    assert_eq!(scroll(&mut front, Goto::Row(500)), (450, 1_000));
    assert_eq!(span(&front.rows), (450, 549));
    assert_eq!(scroll(&mut front, Goto::Row(0)), (0, 1_000));
    assert_eq!(span(&front.rows), (0, 99));
    assert_eq!(scroll(&mut front, Goto::Row(5_000)), (900, 1_000));
    assert_eq!(span(&front.rows), (900, 999));
    assert_eq!(scroll(&mut front, Goto::Row(200)), (150, 1_000));
    front.show(everything());
    assert_eq!(span(&front.rows), (150, 249));
    assert_eq!(scroll(&mut front, Goto::Latest), (900, 1_000));
    assert_eq!(span(&front.rows), (900, 999));
}

#[test]
fn new_lines_slide_the_window_only_while_it_shows_the_latest() {
    let files = TestFiles::default();
    files.append(PATH, &numbered(0..300));
    let mut front = open(&files);
    assert_eq!(span(&front.rows), (200, 299));

    files.append(PATH, &numbered(300..310));
    front.until_rows("the window to slide", |rows| {
        shown(rows).last() == Some(&309)
    });
    assert_eq!(span(&front.rows), (210, 309));

    scroll(&mut front, Goto::Row(210));
    assert_eq!(span(&front.rows), (160, 259));
    files.append(PATH, &numbered(310..320));
    front.wait(
        "the new total",
        |update, _| matches!(update, Update::Rows { total: 320, rows, .. } if rows.is_empty()),
    );
    assert_eq!(span(&front.rows), (160, 259));
}

#[test]
fn the_next_match_is_brought_into_the_window() {
    let files = TestFiles::default();
    files.append(PATH, &numbered(0..1_000));
    let mut front = open(&files);
    let mut filter = everything();
    filter.text = "needle".into();
    front.show(filter);
    assert_eq!(span(&front.rows), (900, 999));

    front.send(Command::FindHit {
        session: front.session,
        view: front.view,
        from: None,
        forward: true,
    });
    let update = front.wait("the first match", |update, _| {
        matches!(update, Update::Hit { .. })
    });
    let Update::Hit { line: first, .. } = update else {
        unreachable!()
    };
    let at = |front: &Front, id| {
        front.rows.iter().find_map(|row| match row {
            Row::Line { line, .. } if line.id == id => Some(number(line)),
            _ => None,
        })
    };
    assert_eq!(at(&front, first), Some(7));

    front.send(Command::FindHit {
        session: front.session,
        view: front.view,
        from: Some(first),
        forward: false,
    });
    let update = front.wait("the last match", |update, _| {
        matches!(update, Update::Hit { .. })
    });
    let Update::Hit { line: last, .. } = update else {
        unreachable!()
    };
    assert_eq!(at(&front, last), Some(982));
}
