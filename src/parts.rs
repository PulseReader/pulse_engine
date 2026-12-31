use std::sync::Arc;

use pulse_core::{Clock, Clouds, Format, Keeper, Place, Problem, Servers, Workspace};

use crate::Diagnostics;

pub const WINDOW: usize = 2_000;

pub struct Parts {
    pub this_computer: Arc<dyn Place>,
    pub servers: Arc<dyn Servers>,
    pub clouds: Arc<dyn Clouds>,
    pub formats: Vec<Arc<dyn Format>>,
    pub zone: Clock,
    pub keeper: Box<dyn Keeper>,
    pub diagnostics: Option<Diagnostics>,
    pub window: usize,
}

pub struct ReadOnly(pub Box<dyn Keeper>);

impl Keeper for ReadOnly {
    fn load(&mut self) -> Result<Workspace, Problem> {
        self.0.load()
    }

    fn save(&mut self, _: &Workspace) -> Result<(), Problem> {
        Ok(())
    }
}
