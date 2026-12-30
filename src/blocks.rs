use std::sync::{Arc, Mutex, PoisonError};

use pulse_core::{
    Assembler, BlockAt, FileInfo, Index, Kept, Line, Millis, Severity, SourceId, read_block,
    read_line,
};

pub(crate) use pulse_core::BlockLines;

pub(crate) const BLOCK_LINES: usize = if cfg!(test) {
    512
} else {
    pulse_core::BLOCK_LINES
};
pub(crate) const KEPT: usize = 6;
pub(crate) const FIRST_LOOK: u64 = 4 * 1024;

pub(crate) struct Origin {
    pub bytes: Arc<dyn Kept>,
    pub server: Option<Arc<dyn Index>>,
    pub info: FileInfo,
    pub number: u32,
    pub assembler: Assembler,
}

pub(crate) struct Block {
    pub origin: Arc<Origin>,
    pub source: SourceId,
    pub at: BlockAt,
    pub piece: usize,
}

impl Block {
    pub fn len(&self) -> u64 {
        self.at.to - self.at.from
    }

    pub fn read(&self) -> Option<Vec<Arc<Line>>> {
        let mut bytes = vec![0; self.len() as usize];
        let Origin {
            info,
            number,
            assembler,
            bytes: held,
            ..
        } = &*self.origin;
        held.read_exact_at(&mut bytes, self.at.from).ok()?;
        read_block(assembler, info, *number, &self.at, &bytes)
    }

    pub fn line(&self, at: Millis, offset: u64, severity: Option<Severity>) -> Option<Arc<Line>> {
        let room = self.at.to.checked_sub(offset)?;
        let mut wanted = FIRST_LOOK.min(room);
        let bytes = loop {
            let mut bytes = vec![0; wanted as usize];
            self.origin.bytes.read_exact_at(&mut bytes, offset).ok()?;
            if let Some(end) = bytes.iter().position(|byte| *byte == b'\n') {
                bytes.truncate(end + 1);
                break bytes;
            }
            if wanted == room {
                break bytes;
            }
            wanted = (wanted * 8).min(room);
        };
        self.parse(at, offset, severity, &bytes)
    }

    pub fn start_of(&self, offset: u64) -> Vec<u8> {
        vec![0; FIRST_LOOK.min(self.at.to.saturating_sub(offset)) as usize]
    }

    pub fn parse_start(
        &self,
        at: Millis,
        offset: u64,
        severity: Option<Severity>,
        bytes: &[u8],
    ) -> Option<Arc<Line>> {
        let whole = offset + bytes.len() as u64 == self.at.to;
        match bytes.iter().position(|byte| *byte == b'\n') {
            Some(end) => self.parse(at, offset, severity, &bytes[..=end]),
            None if whole => self.parse(at, offset, severity, bytes),
            None => None,
        }
    }

    fn parse(
        &self,
        at: Millis,
        offset: u64,
        severity: Option<Severity>,
        bytes: &[u8],
    ) -> Option<Arc<Line>> {
        let Origin {
            info,
            number,
            assembler,
            ..
        } = &*self.origin;
        read_line(assembler, info, *number, offset, at, severity, bytes)
    }
}

#[derive(Default)]
pub(crate) struct Cache {
    held: Mutex<Vec<(u32, BlockLines)>>,
}

impl Cache {
    pub fn get(&self, block: u32) -> Option<BlockLines> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let found = held.iter().position(|(number, _)| *number == block)?;
        let entry = held.remove(found);
        let lines = entry.1.clone();
        held.push(entry);
        Some(lines)
    }

    pub fn put(&self, block: u32, lines: BlockLines) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.retain(|(number, _)| *number != block);
        while held.len() >= KEPT {
            held.remove(0);
        }
        held.push((block, lines));
    }

    pub fn forget(&self, keep: impl Fn(u32) -> bool) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.retain(|(number, _)| keep(*number));
    }
}
