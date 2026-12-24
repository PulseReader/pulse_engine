use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use pulse_core::{
    Answer, Ask, FieldRole, FileInfo, FileSet, Format, Keeper, Millis, Parsed, ParsedField, Place,
    Problem, ProblemKind, Question, Reader, Secret, Server, Servers, SignIn, Workspace, rotation,
};

use crate::{Parts, connect::lock};

#[derive(Clone)]
struct Held {
    bytes: Vec<u8>,
    identity: u64,
    modified: Millis,
    readable: bool,
    shown_size: Option<u64>,
}

#[derive(Default)]
struct Disk {
    files: BTreeMap<String, Held>,
    identities: u64,
    changes: Millis,
    down: bool,
    anonymous: bool,
}

#[derive(Clone, Default)]
pub struct TestFiles(Arc<Mutex<Disk>>);

fn lost() -> Problem {
    Problem::new(
        ProblemKind::ConnectionLost,
        "The connection was lost.",
        "It will be tried again.",
    )
}

fn absent(path: &str) -> Problem {
    Problem::new(ProblemKind::NotFound, format!("{path} isn’t there."), "")
}

fn split(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

impl TestFiles {
    pub fn append(&self, path: &str, text: &str) {
        let mut disk = lock(&self.0);
        disk.changes += 1;
        let modified = disk.changes;
        if !disk.files.contains_key(path) {
            disk.identities += 1;
            let identity = disk.identities;
            disk.files.insert(
                path.into(),
                Held {
                    bytes: Vec::new(),
                    identity,
                    modified,
                    readable: true,
                    shown_size: None,
                },
            );
        }
        if let Some(file) = disk.files.get_mut(path) {
            file.bytes.extend_from_slice(text.as_bytes());
            file.modified = modified;
        }
    }

    pub fn truncate(&self, path: &str) {
        let mut disk = lock(&self.0);
        disk.changes += 1;
        let modified = disk.changes;
        if let Some(file) = disk.files.get_mut(path) {
            file.bytes.clear();
            file.modified = modified;
        }
    }

    pub fn rotate(&self, path: &str, keep: u32) {
        self.rotate_from(path, keep, 1, "");
    }

    pub fn rotate_from_zero(&self, path: &str, keep: u32, suffix: &str) {
        self.rotate_from(path, keep, 0, suffix);
    }

    fn rotate_from(&self, path: &str, keep: u32, first: u32, suffix: &str) {
        {
            let mut disk = lock(&self.0);
            for number in (first..first + keep - 1).rev() {
                if let Some(file) = disk.files.remove(&format!("{path}.{number}{suffix}")) {
                    disk.files
                        .insert(format!("{path}.{}{suffix}", number + 1), file);
                }
            }
            if let Some(mut file) = disk.files.remove(path) {
                if !suffix.is_empty() {
                    disk.identities += 1;
                    file.identity = disk.identities;
                    file.shown_size = Some(file.bytes.len() as u64 / 4);
                }
                disk.files.insert(format!("{path}.{first}{suffix}"), file);
            }
        }
        self.append(path, "");
    }

    pub fn forbid(&self, path: &str) {
        if let Some(file) = lock(&self.0).files.get_mut(path) {
            file.readable = false;
        }
    }

    pub fn set_down(&self, down: bool) {
        lock(&self.0).down = down;
    }

    pub fn without_identities(&self) {
        lock(&self.0).anonymous = true;
    }

    fn folder(&self, folder: &str) -> Result<Vec<FileInfo>, Problem> {
        let disk = lock(&self.0);
        if disk.down {
            return Err(lost());
        }
        Ok(disk
            .files
            .iter()
            .filter(|(path, _)| split(path).0 == folder)
            .map(|(path, file)| FileInfo {
                name: split(path).1.into(),
                path: path.clone(),
                size: file.shown_size.unwrap_or(file.bytes.len() as u64),
                modified: Some(file.modified),
                identity: (!disk.anonymous).then_some(file.identity),
                can_read: file.readable,
            })
            .collect())
    }

    fn read_at(&self, info: &FileInfo, from: u64, into: &mut [u8]) -> Result<usize, Problem> {
        let disk = lock(&self.0);
        if disk.down {
            return Err(lost());
        }
        let file = match info.identity {
            Some(identity) => disk.files.values().find(|file| file.identity == identity),
            None => disk.files.get(&info.path),
        }
        .ok_or_else(|| absent(&info.path))?;
        if !file.readable {
            return Err(Problem::new(
                ProblemKind::NotAllowed,
                format!("{} can’t be read.", info.path),
                "Ask for read access.",
            ));
        }
        let from = (from as usize).min(file.bytes.len());
        let count = into.len().min(file.bytes.len() - from);
        into[..count].copy_from_slice(&file.bytes[from..from + count]);
        Ok(count)
    }
}

struct TestReader {
    files: TestFiles,
    folder: String,
    name: String,
}

impl Reader for TestReader {
    fn files(&mut self) -> Result<Vec<FileInfo>, Problem> {
        let mut files = self.files.folder(&self.folder)?;
        files.retain(|file| rotation(&file.name).0 == self.name);
        Ok(files)
    }

    fn read(&mut self, file: &FileInfo, from: u64, into: &mut [u8]) -> Result<usize, Problem> {
        self.files.read_at(file, from, into)
    }

    fn wait(&mut self, longest: Duration) {
        thread::sleep(longest.min(Duration::from_millis(5)));
    }
}

impl Place for TestFiles {
    fn list(&self, folder: &str) -> Result<Vec<FileInfo>, Problem> {
        self.folder(folder)
    }

    fn reader(&self, set: &FileSet) -> Result<Box<dyn Reader>, Problem> {
        let folder = set.files.first().map_or("", |file| split(&file.path).0);
        Ok(Box::new(TestReader {
            files: self.clone(),
            folder: folder.into(),
            name: set.name.clone(),
        }))
    }
}

#[derive(Clone, Default)]
pub struct TestServers {
    pub files: TestFiles,
    pub known: Vec<Server>,
    pub trusted: bool,
    pub password: String,
    pub connections: Arc<AtomicUsize>,
}

impl TestServers {
    pub fn server(name: &str, sign_in: SignIn) -> Server {
        Server {
            name: name.into(),
            host: format!("{name}.example"),
            port: 22,
            user: "reader".into(),
            sign_in,
        }
    }
}

fn refused() -> Problem {
    Problem::new(ProblemKind::SignInRefused, "Sign-in was refused.", "")
}

impl Servers for TestServers {
    fn known(&self) -> Vec<Server> {
        self.known.clone()
    }

    fn connect(&self, server: &Server, ask: &dyn Ask) -> Result<Arc<dyn Place>, Problem> {
        self.files.folder("")?;
        if !self.trusted {
            let answer = ask.ask(Question::TrustServer {
                server: server.name.clone(),
                key_type: "ssh-ed25519".into(),
                fingerprint: "SHA256:test".into(),
            });
            if !matches!(answer, Some(Answer::Trust)) {
                return Err(refused());
            }
        }
        if server.sign_in == SignIn::Password {
            let answer = ask.ask(Question::Password {
                server: server.name.clone(),
                user: server.user.clone(),
            });
            let Some(Answer::Secret(secret)) = answer else {
                return Err(refused());
            };
            if secret.reveal() != Secret::new(self.password.clone()).reveal() {
                return Err(refused());
            }
        }
        self.connections.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(self.files.clone()))
    }
}

pub struct TestFormat;

impl Format for TestFormat {
    fn name(&self) -> &str {
        "Test"
    }

    fn parse(&self, line: &str, _: &FileInfo) -> Option<Parsed> {
        let mut words = line.split(' ');
        let at: Millis = words.next()?.parse().ok()?;
        let level = words.next()?;
        let field = |name: &str, value: &str, role| ParsedField {
            name: name.into(),
            value: value.into(),
            range: 0..0,
            role,
        };
        let mut fields = vec![field("level", level, FieldRole::Level)];
        let mut message = Vec::new();
        for word in words {
            match word.split_once('=') {
                Some((name, value)) => fields.push(field(name, value, FieldRole::Extra)),
                None => message.push(word),
            }
        }
        fields.push(field("message", &message.join(" "), FieldRole::Message));
        Some(Parsed {
            at: Some(at),
            fields,
        })
    }
}

#[derive(Clone, Default)]
pub struct TestKeeper {
    pub workspace: Arc<Mutex<Workspace>>,
    pub saves: Arc<AtomicUsize>,
}

impl Keeper for TestKeeper {
    fn load(&mut self) -> Result<Workspace, Problem> {
        Ok(lock(&self.workspace).clone())
    }

    fn save(&mut self, workspace: &Workspace) -> Result<(), Problem> {
        *lock(&self.workspace) = workspace.clone();
        self.saves.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

pub fn parts(files: &TestFiles, servers: &TestServers, keeper: &TestKeeper) -> Parts {
    Parts {
        this_computer: Arc::new(files.clone()),
        servers: Arc::new(servers.clone()),
        formats: vec![Arc::new(TestFormat)],
        keeper: Box::new(keeper.clone()),
    }
}
