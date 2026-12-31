use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use pulse_core::{
    Access, Answer, Ask, Bucket, Clouds, EVERY_FILE, FieldRole, FileInfo, FileSet, Format, Keeper,
    Listed, Millis, Parsed, ParsedField, Place, Problem, ProblemKind, Question, Reader, Secret,
    Server, Servers, SignIn, Workspace, base_name,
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
    read: u64,
    streaming: bool,
    broken: BTreeSet<String>,
}

#[derive(Clone, Default)]
pub struct TestFiles(Arc<Mutex<Disk>>);

fn broken(path: &str) -> Problem {
    Problem::new(
        ProblemKind::Unreadable,
        format!("{path} can’t be unpacked."),
        "Check that the file is whole.",
    )
}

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

    pub fn rename(&self, from: &str, to: &str) {
        let mut disk = lock(&self.0);
        disk.changes += 1;
        if let Some(file) = disk.files.remove(from) {
            disk.files.insert(to.into(), file);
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

    pub fn allow(&self, path: &str) {
        if let Some(file) = lock(&self.0).files.get_mut(path) {
            file.readable = true;
        }
    }

    pub fn remove(&self, path: &str) {
        lock(&self.0).files.remove(path);
    }

    pub fn bytes_read(&self) -> u64 {
        lock(&self.0).read
    }

    pub fn pack(&self, path: &str) {
        if let Some(file) = lock(&self.0).files.get_mut(path) {
            file.shown_size = Some(file.bytes.len() as u64 / 10);
        }
    }

    pub fn date(&self, path: &str, modified: Millis) {
        if let Some(file) = lock(&self.0).files.get_mut(path) {
            file.modified = modified;
        }
    }

    pub fn damage(&self, path: &str) {
        lock(&self.0).broken.insert(path.into());
    }

    pub fn unpack_only_as_it_reads(&self) {
        lock(&self.0).streaming = true;
    }

    fn unpacked_size(&self, path: &str) -> Result<Option<u64>, Problem> {
        let disk = lock(&self.0);
        if disk.down {
            return Err(lost());
        }
        if disk.broken.contains(path) {
            return Err(broken(path));
        }
        let size = disk.files.get(path).map(|file| file.bytes.len() as u64);
        Ok(size.filter(|_| !disk.streaming))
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

    fn under(&self, folder: &str) -> Result<Vec<FileInfo>, Problem> {
        let prefix = match folder {
            "" => String::new(),
            folder => format!("{folder}/"),
        };
        let disk = lock(&self.0);
        if disk.down {
            return Err(lost());
        }
        Ok(disk
            .files
            .iter()
            .filter_map(|(path, file)| Some((path.strip_prefix(&prefix)?, path, file)))
            .map(|(name, path, file)| FileInfo {
                name: name.into(),
                path: path.clone(),
                size: file.shown_size.unwrap_or(file.bytes.len() as u64),
                modified: Some(file.modified),
                identity: (!disk.anonymous).then_some(file.identity),
                can_read: file.readable,
            })
            .collect())
    }

    fn read_at(&self, info: &FileInfo, from: u64, into: &mut [u8]) -> Result<usize, Problem> {
        let mut disk = lock(&self.0);
        if disk.down {
            return Err(lost());
        }
        if disk.broken.contains(&info.path) {
            return Err(broken(&info.path));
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
        disk.read += count as u64;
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
        files.retain(|file| base_name(&file.name) == self.name);
        Ok(files)
    }

    fn read(&mut self, file: &FileInfo, from: u64, into: &mut [u8]) -> Result<usize, Problem> {
        self.files.read_at(file, from, into)
    }

    fn wait(&mut self, longest: Duration) {
        thread::sleep(longest.min(Duration::from_millis(5)));
    }

    fn unpacked_size(&mut self, file: &FileInfo) -> Result<Option<u64>, Problem> {
        self.files.unpacked_size(&file.path)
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
pub struct TestClouds {
    pub files: TestFiles,
    pub secret: String,
    pub connections: Arc<AtomicUsize>,
    pub forgotten: Arc<Mutex<Vec<String>>>,
}

impl Clouds for TestClouds {
    fn connect(&self, bucket: &Bucket, ask: &dyn Ask) -> Result<Arc<dyn Place>, Problem> {
        self.files.folder("")?;
        if let Access::Key(id) = &bucket.access {
            let answer = ask.ask(Question::SecretKey {
                bucket: bucket.name.clone(),
                id: id.clone(),
            });
            let Some(Answer::Secret(secret)) = answer else {
                return Err(refused());
            };
            if secret.reveal() != Secret::new(self.secret.clone()).reveal() {
                return Err(refused());
            }
        }
        self.connections.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(TestBucket(self.files.clone())))
    }

    fn forget(&self, bucket: &Bucket) -> Result<(), Problem> {
        lock(&self.forgotten).push(bucket.name.clone());
        Ok(())
    }
}

struct TestBucket(TestFiles);

fn keyed(mut files: Vec<FileInfo>) -> Vec<FileInfo> {
    for file in &mut files {
        let mut hasher = DefaultHasher::new();
        file.path.hash(&mut hasher);
        file.identity = Some(hasher.finish());
    }
    files
}

struct TestBucketReader {
    files: TestFiles,
    folder: String,
    set: String,
}

impl Reader for TestBucketReader {
    fn files(&mut self) -> Result<Vec<FileInfo>, Problem> {
        let mut files = keyed(self.files.under(&self.folder)?);
        if self.set != EVERY_FILE {
            files.retain(|file| !file.name.contains('/') && base_name(&file.name) == self.set);
        }
        Ok(files)
    }

    fn read(&mut self, file: &FileInfo, from: u64, into: &mut [u8]) -> Result<usize, Problem> {
        let stored = FileInfo {
            identity: None,
            ..file.clone()
        };
        self.files.read_at(&stored, from, into)
    }

    fn wait(&mut self, longest: Duration) {
        thread::sleep(longest.min(Duration::from_millis(5)));
    }

    fn unpacked_size(&mut self, file: &FileInfo) -> Result<Option<u64>, Problem> {
        self.files.unpacked_size(&file.path)
    }
}

impl Place for TestBucket {
    fn list(&self, folder: &str) -> Result<Vec<FileInfo>, Problem> {
        Ok(self.browse(folder)?.files)
    }

    fn reader(&self, set: &FileSet) -> Result<Box<dyn Reader>, Problem> {
        let folder = set.files.first().map_or("", |file| split(&file.path).0);
        self.reader_in(folder, set)
    }

    fn browse(&self, folder: &str) -> Result<Listed, Problem> {
        let (below, files): (Vec<_>, Vec<_>) = keyed(self.0.under(folder)?)
            .into_iter()
            .partition(|file| file.name.contains('/'));
        let folders: BTreeSet<String> = below
            .iter()
            .filter_map(|file| file.name.split_once('/'))
            .map(|(name, _)| name.to_string())
            .collect();
        Ok(Listed {
            folders: folders.into_iter().collect(),
            files,
        })
    }

    fn list_all(&self, folder: &str) -> Result<Vec<FileInfo>, Problem> {
        Ok(keyed(self.0.under(folder)?))
    }

    fn reader_in(&self, folder: &str, set: &FileSet) -> Result<Box<dyn Reader>, Problem> {
        Ok(Box::new(TestBucketReader {
            files: self.0.clone(),
            folder: folder.into(),
            set: set.name.clone(),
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
    pub full: Arc<AtomicBool>,
    pub outside: Arc<AtomicBool>,
}

impl Keeper for TestKeeper {
    fn load(&mut self) -> Result<Workspace, Problem> {
        Ok(lock(&self.workspace).clone())
    }

    fn save(&mut self, workspace: &Workspace) -> Result<(), Problem> {
        if self.full.load(Ordering::Relaxed) {
            return Err(Problem::new(
                ProblemKind::DiskFull,
                "The disk is full.",
                "Free some space.",
            ));
        }
        *lock(&self.workspace) = workspace.clone();
        self.saves.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn reload(&mut self) -> Result<Option<Workspace>, Problem> {
        let changed = self.outside.swap(false, Ordering::Relaxed);
        Ok(changed.then(|| lock(&self.workspace).clone()))
    }
}

pub fn parts(files: &TestFiles, servers: &TestServers, keeper: &TestKeeper) -> Parts {
    Parts {
        this_computer: Arc::new(files.clone()),
        servers: Arc::new(servers.clone()),
        clouds: Arc::new(TestClouds::default()),
        formats: vec![Arc::new(TestFormat)],
        zone: pulse_core::Clock::UTC,
        keeper: Box::new(keeper.clone()),
        diagnostics: None,
        window: usize::MAX,
    }
}
