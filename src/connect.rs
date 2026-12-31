use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
};

use pulse_core::{
    Answer, Ask, Bucket, Clouds, Location, Place, Problem, ProblemKind, Question, Server, Servers,
};

use crate::{Update, engine::Event};

#[derive(Default)]
struct Slot {
    finished: AtomicU64,
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    place: Option<Arc<dyn Place>>,
    failed: Option<(u64, Problem)>,
}

pub(crate) struct Connections {
    this_computer: Arc<dyn Place>,
    servers: Arc<dyn Servers>,
    clouds: Arc<dyn Clouds>,
    added: Mutex<HashMap<String, Server>>,
    buckets: Mutex<HashMap<String, Bucket>>,
    open: Mutex<HashMap<Location, Arc<Slot>>>,
    events: mpsc::Sender<Event>,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|broken| broken.into_inner())
}

impl Connections {
    pub fn new(
        this_computer: Arc<dyn Place>,
        servers: Arc<dyn Servers>,
        clouds: Arc<dyn Clouds>,
        events: mpsc::Sender<Event>,
    ) -> Self {
        Self {
            this_computer,
            servers,
            clouds,
            added: Mutex::default(),
            buckets: Mutex::default(),
            open: Mutex::default(),
            events,
        }
    }

    pub fn known(&self) -> Vec<Server> {
        let added = lock(&self.added);
        let mut known = self.servers.known();
        for held in &mut known {
            if let Some(server) = added.get(&held.name) {
                *held = server.clone();
            }
        }
        let mut others: Vec<_> = added
            .values()
            .filter(|server| known.iter().all(|held| held.name != server.name))
            .cloned()
            .collect();
        others.sort_by(|a, b| a.name.cmp(&b.name));
        known.extend(others);
        known
    }

    pub fn configured(&self, server: &Server) -> bool {
        self.servers.known().contains(server)
    }

    pub fn added(&self, name: &str) -> Option<Server> {
        lock(&self.added).get(name).cloned()
    }

    pub fn replace(&self, old: &[Server], new: &[Server]) {
        for gone in old {
            if new.iter().all(|server| server.name != gone.name) {
                lock(&self.added).remove(&gone.name);
                self.close(&Location::Server(gone.name.clone()));
            }
        }
        for server in new {
            if !old.contains(server) {
                self.add(server.clone());
            }
        }
    }

    pub fn replace_buckets(&self, old: &[Bucket], new: &[Bucket]) {
        for gone in old {
            if new.iter().all(|bucket| bucket.name != gone.name) {
                lock(&self.buckets).remove(&gone.name);
                self.close(&Location::Cloud(gone.name.clone()));
            }
        }
        for bucket in new {
            if !old.contains(bucket) {
                self.add_bucket(bucket.clone());
            }
        }
    }

    pub fn close(&self, location: &Location) {
        lock(&self.open).remove(location);
    }

    pub fn add(&self, server: Server) {
        self.close(&Location::Server(server.name.clone()));
        lock(&self.added).insert(server.name.clone(), server);
    }

    pub fn add_bucket(&self, bucket: Bucket) {
        let location = Location::Cloud(bucket.name.clone());
        let held = lock(&self.buckets).insert(bucket.name.clone(), bucket.clone());
        if held.is_some_and(|held| held != bucket) {
            self.close(&location);
        }
    }

    pub fn bucket(&self, name: &str) -> Option<Bucket> {
        lock(&self.buckets).get(name).cloned()
    }

    pub fn forget_bucket(&self, bucket: &Bucket) -> Result<(), Problem> {
        self.replace_buckets(std::slice::from_ref(bucket), &[]);
        self.clouds.forget(bucket)
    }

    fn connect(&self, location: &Location) -> Result<Arc<dyn Place>, Problem> {
        let asking = Asking {
            connections: self,
            location,
        };
        match location {
            Location::ThisComputer => Ok(self.this_computer.clone()),
            Location::Server(name) => {
                let server = self
                    .known()
                    .into_iter()
                    .find(|server| server.name == *name)
                    .ok_or_else(|| {
                        Problem::new(
                            ProblemKind::NotFound,
                            format!("No server is called {name}."),
                            "Add it again.",
                        )
                    })?;
                self.servers.connect(&server, &asking)
            }
            Location::Cloud(name) => {
                let bucket = self.bucket(name).ok_or_else(|| {
                    Problem::new(
                        ProblemKind::NotFound,
                        format!("No bucket is saved as {name}."),
                        "Add it again.",
                    )
                })?;
                self.clouds.connect(&bucket, &asking)
            }
        }
    }

    pub fn place(&self, location: &Location) -> Result<Arc<dyn Place>, Problem> {
        if *location == Location::ThisComputer {
            return Ok(self.this_computer.clone());
        }
        let slot = lock(&self.open)
            .entry(location.clone())
            .or_default()
            .clone();
        let finished = slot.finished.load(Ordering::SeqCst);
        let mut held = lock(&slot.held);
        if let Some(place) = &held.place {
            return Ok(place.clone());
        }
        if let Some((attempt, problem)) = &held.failed
            && *attempt > finished
        {
            return Err(problem.clone());
        }
        let result = self.connect(location);
        let attempt = slot.finished.fetch_add(1, Ordering::SeqCst) + 1;
        held.place = result.as_ref().ok().cloned();
        held.failed = result
            .as_ref()
            .err()
            .map(|problem| (attempt, problem.clone()));
        result
    }

    pub fn forget(&self, location: &Location, failed: &Arc<dyn Place>) {
        let Some(slot) = lock(&self.open).get(location).cloned() else {
            return;
        };
        let mut held = lock(&slot.held);
        if held
            .place
            .as_ref()
            .is_some_and(|place| Arc::ptr_eq(place, failed))
        {
            held.place = None;
        }
    }
}

struct Asking<'a> {
    connections: &'a Connections,
    location: &'a Location,
}

impl Ask for Asking<'_> {
    fn ask(&self, question: Question) -> Option<Answer> {
        let (reply, answer) = mpsc::channel();
        let event = Event::Question {
            location: self.location.clone(),
            question,
            reply,
        };
        self.connections.events.send(event).ok()?;
        answer.recv().ok()
    }

    fn tell(&self, problem: Problem) {
        let update = Update::Problem {
            session: None,
            problem,
        };
        let _ = self.connections.events.send(Event::Tell(update));
    }
}
