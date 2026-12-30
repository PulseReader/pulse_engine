use std::{
    sync::{Arc, Condvar, Mutex, PoisonError},
    time::Duration,
};

const AT_ONCE: usize = 3;
const LOOK_AGAIN: Duration = Duration::from_millis(50);

pub(crate) struct Turns {
    free: Mutex<usize>,
    freed: Condvar,
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            free: Mutex::new(AT_ONCE),
            freed: Condvar::new(),
        }
    }
}

pub(crate) struct Turn(Arc<Turns>);

impl Turns {
    pub fn take(self: &Arc<Self>, give_up: impl Fn() -> bool) -> Option<Turn> {
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        while *free == 0 {
            if give_up() {
                return None;
            }
            free = self
                .freed
                .wait_timeout(free, LOOK_AGAIN)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        *free -= 1;
        Some(Turn(self.clone()))
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.0.freed.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_few_hold_a_turn_at_once() {
        let turns = Arc::new(Turns::default());
        let held: Vec<_> = (0..AT_ONCE).map(|_| turns.take(|| false)).collect();
        assert!(held.iter().all(Option::is_some));
        assert!(turns.take(|| true).is_none());
        drop(held);
        assert!(turns.take(|| true).is_some());
    }
}
