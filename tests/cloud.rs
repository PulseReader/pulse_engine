mod common;

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use common::{Front, question};
use pulse_core::{Access, Answer, Bucket, Change, Load, Location, Provider, Row, Secret, UNMAPPED};
use pulse_engine::{
    Command, Parts, Update, everything,
    testing::{TestClouds, TestFiles, TestKeeper, TestServers, parts},
};

fn bucket(access: Access) -> Bucket {
    Bucket {
        name: "s3://logs".into(),
        provider: Provider::S3,
        container: "logs".into(),
        access,
        ..Bucket::default()
    }
}

fn location() -> Location {
    Location::Cloud("s3://logs".into())
}

fn stage(clouds: &TestClouds) -> (Front, TestKeeper) {
    let keeper = TestKeeper::default();
    let front = Front::start(Parts {
        clouds: Arc::new(clouds.clone()),
        ..parts(&TestFiles::default(), &TestServers::default(), &keeper)
    });
    (front, keeper)
}

fn connect(front: &mut Front) {
    front.send(Command::ConnectBucket(bucket(Access::Computer)));
    front.wait("the bucket", |u, _| matches!(u, Update::BucketConnected(_)));
}

fn add_folder(front: &mut Front, folder: &str, load: Load) {
    connect(front);
    front.send(Command::AddFolder {
        project: UNMAPPED,
        location: location(),
        folder: folder.into(),
        load,
    });
    front.wait(
        "the source",
        |u, _| matches!(u, Update::Workspace(w) if !w.sources.is_empty()),
    );
}

fn shown(front: &mut Front, wanted: &[&str]) {
    front.until_rows(&format!("{wanted:?}"), |rows| {
        let lines: Vec<_> = rows
            .iter()
            .filter_map(|row| match row {
                Row::Line { line, .. } => Some(&*line.message),
                Row::Marker { .. } => None,
            })
            .collect();
        lines == wanted
    });
}

#[test]
fn every_file_in_a_folder_is_read_and_new_ones_are_followed() {
    let clouds = TestClouds::default();
    let files = &clouds.files;
    files.append("app/old.log", "1 INFO one\n");
    files.append("app/2026/new.log", "2 WARN two\n");
    files.append("other/x.log", "3 INFO elsewhere\n");
    let (mut front, _) = stage(&clouds);
    add_folder(&mut front, "app/", Load::Everything);
    front.open(UNMAPPED, true);
    front.show(everything());
    shown(&mut front, &["one", "two"]);

    files.append("app/2027/later.log", "4 ERROR four\n");
    shown(&mut front, &["one", "two", "four"]);

    files.append("app/old.log", "5 INFO five\n");
    shown(&mut front, &["one", "two", "four", "five"]);

    files.append("app/2027/later.log", "6 INFO si");
    files.append("app/2027/later.log", "x\n");
    shown(&mut front, &["one", "two", "four", "five", "six"]);

    files.truncate("app/old.log");
    files.append("app/old.log", "7 INFO seven\n");
    shown(&mut front, &["one", "two", "four", "five", "six", "seven"]);
}

#[test]
fn a_compressed_object_that_appears_is_read_once() {
    let clouds = TestClouds::default();
    let files = &clouds.files;
    files.append("a.log", "1 INFO one\n");
    let (mut front, _) = stage(&clouds);
    add_folder(&mut front, "", Load::Everything);
    front.open(UNMAPPED, true);
    front.show(everything());
    shown(&mut front, &["one"]);

    files.append("b.log.gz", "2 INFO two");
    files.pack("b.log.gz");
    shown(&mut front, &["one", "two"]);

    files.append("a.log", "3 INFO three\n");
    shown(&mut front, &["one", "two", "three"]);
}

#[test]
fn a_named_log_in_a_bucket_follows_its_rotation() {
    let clouds = TestClouds::default();
    let files = &clouds.files;
    files.append("svc/app.log", "1 INFO a\n2 INFO b\n");
    let (mut front, _) = stage(&clouds);
    connect(&mut front);
    front.send(Command::Browse {
        location: location(),
        folder: "svc".into(),
    });
    let update = front.wait("files", |u, _| matches!(u, Update::Folder { .. }));
    let Update::Folder { sets, folders, .. } = update else {
        unreachable!()
    };
    assert!(folders.is_empty());
    front.send(Command::AddRemote {
        project: UNMAPPED,
        location: location(),
        sets,
        load: Load::Everything,
    });
    front.open(UNMAPPED, true);
    front.show(everything());
    shown(&mut front, &["a", "b"]);

    files.append("svc/app.log.1", "1 INFO a\n2 INFO b\n3 INFO c\n");
    files.truncate("svc/app.log");
    files.append("svc/app.log", "4 INFO d\n");
    shown(&mut front, &["a", "b", "c", "d"]);
}

#[test]
fn a_secret_key_is_asked_for_and_a_used_bucket_is_kept() {
    let clouds = TestClouds {
        secret: "hunter2".into(),
        ..TestClouds::default()
    };
    clouds.files.append("a.log", "1 INFO one\n");
    let (mut front, keeper) = stage(&clouds);
    front.send(Command::ConnectBucket(bucket(Access::Key("AKIA1".into()))));
    let id = question(&mut front);
    front.send(Command::Answer {
        question: id,
        answer: Answer::Secret(Secret::new("hunter2".into())),
    });
    front.wait(
        "the saved bucket",
        |u, _| matches!(u, Update::Workspace(w) if w.buckets.len() == 1),
    );
    front.wait("the bucket", |u, _| matches!(u, Update::BucketConnected(_)));
    front.send(Command::AddFolder {
        project: UNMAPPED,
        location: location(),
        folder: String::new(),
        load: Load::Everything,
    });
    let update = front.wait(
        "the source",
        |u, _| matches!(u, Update::Workspace(w) if !w.sources.is_empty()),
    );
    let Update::Workspace(workspace) = update else {
        unreachable!()
    };
    let source = workspace.sources[0].id;

    front.send(Command::Change(Change::ForgetBucket("s3://logs".into())));
    front.wait("a refusal", |u, _| matches!(u, Update::Problem { .. }));
    front.send(Command::Change(Change::RemoveSource(source)));
    front.send(Command::Change(Change::ForgetBucket("s3://logs".into())));
    front.wait(
        "no buckets",
        |u, _| matches!(u, Update::Workspace(w) if w.buckets.is_empty()),
    );
    assert_eq!(*clouds.forgotten.lock().unwrap(), ["s3://logs"]);
    assert_eq!(clouds.connections.load(Ordering::Relaxed), 1);
    front.engine.stop(Duration::from_secs(5));
    assert!(keeper.workspace.lock().unwrap().buckets.is_empty());
}

#[test]
fn only_the_newest_files_of_a_very_large_folder_are_read() {
    let clouds = TestClouds::default();
    for n in 0..5_003 {
        clouds
            .files
            .append(&format!("{n:05}.log"), &format!("{n} INFO line{n}\n"));
    }
    let (mut front, _) = stage(&clouds);
    add_folder(&mut front, "", Load::LastLines(3));
    front.send(Command::Open {
        request: 1,
        project: UNMAPPED,
        sources: None,
        stream: false,
    });
    front.wait("the notice", |u, _| {
        matches!(u, Update::Problem { problem, .. }
            if problem.what == "Only the newest 5000 of 5003 files are read.")
    });
}
