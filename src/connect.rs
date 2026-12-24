use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
};

use pulse_core::{Answer, Ask, Location, Place, Problem, ProblemKind, Question, Server, Servers};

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
    added: Mutex<HashMap<String, Server>>,
    open: Mutex<HashMap<String, Arc<Slot>>>,
    events: mpsc::Sender<Event>,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|broken| broken.into_inner())
}

impl Connections {
    pub fn new(
        this_computer: Arc<dyn Place>,
        servers: Arc<dyn Servers>,
        events: mpsc::Sender<Event>,
    ) -> Self {
        Self {
            this_computer,
            servers,
            added: Mutex::default(),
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
                lock(&self.open).remove(&gone.name);
            }
        }
        for server in new {
            if !old.contains(server) {
                self.add(server.clone());
            }
        }
    }

    pub fn close(&self, name: &str) {
        lock(&self.open).remove(name);
    }

    pub fn add(&self, server: Server) {
        lock(&self.open).remove(&server.name);
        lock(&self.added).insert(server.name.clone(), server);
    }

    pub fn place(&self, location: &Location) -> Result<Arc<dyn Place>, Problem> {
        let Location::Server(name) = location else {
            return Ok(self.this_computer.clone());
        };
        let slot = lock(&self.open).entry(name.clone()).or_default().clone();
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
        let asking = Asking {
            connections: self,
            server: name,
        };
        let result = self.servers.connect(&server, &asking);
        let attempt = slot.finished.fetch_add(1, Ordering::SeqCst) + 1;
        held.place = result.as_ref().ok().cloned();
        held.failed = result
            .as_ref()
            .err()
            .map(|problem| (attempt, problem.clone()));
        result
    }

    pub fn forget(&self, location: &Location, failed: &Arc<dyn Place>) {
        let Location::Server(name) = location else {
            return;
        };
        let Some(slot) = lock(&self.open).get(name).cloned() else {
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
    server: &'a str,
}

impl Ask for Asking<'_> {
    fn ask(&self, question: Question) -> Option<Answer> {
        let (reply, answer) = mpsc::channel();
        let event = Event::Question {
            server: self.server.into(),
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
