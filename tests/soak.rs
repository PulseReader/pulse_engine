mod common;

use std::{
    collections::HashMap,
    env, thread,
    time::{Duration, Instant},
};

use common::{Front, stage};
use pulse_core::{Row, UNMAPPED};
use pulse_engine::{everything, testing::TestFiles};

const PATHS: [&str; 3] = ["/l/one.log", "/l/zero.log", "/l/packed.log"];

fn rotate(files: &TestFiles, source: usize) {
    match source {
        0 => files.rotate(PATHS[0], 5),
        1 => files.rotate_from_zero(PATHS[1], 5, ""),
        _ => files.rotate_from_zero(PATHS[2], 5, ".gz"),
    }
}

fn write(files: TestFiles, length: Duration) -> [u64; 3] {
    let start = Instant::now();
    let mut written = [0u64; 3];
    let mut at = 1_000u64;
    let mut turn = 0u64;
    while start.elapsed() < length {
        turn += 1;
        let source = (turn % 3) as usize;
        for _ in 0..1 + turn % 4 {
            at += 1;
            let line = format!("{at} INFO s{source} n{}\n", written[source]);
            written[source] += 1;
            if turn.is_multiple_of(11) {
                let (first, rest) = line.split_at(line.len() / 2);
                files.append(PATHS[source], first);
                thread::sleep(Duration::from_millis(3));
                files.append(PATHS[source], rest);
            } else {
                files.append(PATHS[source], &line);
            }
        }
        if turn % 97 < 3 {
            thread::sleep(Duration::from_millis(30));
            rotate(&files, source);
        }
        thread::sleep(Duration::from_millis(5));
    }
    written
}

fn drain(front: &mut Front) {
    while front.take().is_some() {}
}

#[test]
#[ignore = "runs for ten minutes; set PULSE_SOAK_SECONDS to change it"]
fn writing_and_rotating_for_ten_minutes_loses_and_repeats_nothing() {
    let seconds = env::var("PULSE_SOAK_SECONDS")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(600);
    let files = TestFiles::default();
    for path in PATHS {
        files.append(path, "");
    }
    let (mut front, _) = stage(&files);
    front.add(&PATHS);
    front.open(UNMAPPED, true);
    front.show(everything());

    let writer = {
        let files = files.clone();
        thread::spawn(move || write(files, Duration::from_secs(seconds)))
    };
    while !writer.is_finished() {
        drain(&mut front);
        thread::sleep(Duration::from_millis(5));
    }
    let written = writer.join().unwrap();
    let total: u64 = written.iter().sum();
    let lines = |front: &Front| {
        front
            .rows
            .iter()
            .filter(|row| matches!(row, Row::Line { .. }))
            .count() as u64
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while lines(&front) < total && Instant::now() < deadline {
        drain(&mut front);
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_secs(2));
    drain(&mut front);

    let mut seen: HashMap<&str, u32> = HashMap::new();
    let mut markers = 0;
    for row in &front.rows {
        match row {
            Row::Line { line, .. } => *seen.entry(&line.message).or_default() += 1,
            Row::Marker { .. } => markers += 1,
        }
    }
    let mut lost = Vec::new();
    let mut repeated = Vec::new();
    for (source, count) in written.iter().enumerate() {
        for n in 0..*count {
            let message = format!("s{source} n{n}");
            match seen.remove(message.as_str()) {
                Some(1) => {}
                Some(_) => repeated.push(message),
                None => lost.push(message),
            }
        }
    }
    println!("{total} lines written over {seconds} s, {markers} rotations marked");
    assert!(
        lost.is_empty(),
        "lost {}: {:?}",
        lost.len(),
        &lost[..lost.len().min(9)]
    );
    assert!(
        repeated.is_empty(),
        "repeated {}: {:?}",
        repeated.len(),
        &repeated[..repeated.len().min(9)]
    );
    assert!(seen.is_empty(), "unexpected: {:?}", seen.keys().take(9));
}
