use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt},
    path::Path,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

const PAGE: usize = 16_384;
const PAGES: usize = 4;

pub(crate) fn scratch() -> io::Result<File> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    scratch_in(
        &std::env::temp_dir().join("PulseReader"),
        NEXT.fetch_add(1, Ordering::Relaxed),
    )
}

fn scratch_in(folder: &Path, number: u64) -> io::Result<File> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(folder)?;
    let path = folder.join(format!("lines-{}-{number}", std::process::id()));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)?;
    fs::remove_file(&path)?;
    Ok(file)
}

pub(crate) trait Fixed: Copy + Default {
    const SIZE: usize;
    fn put(self, into: &mut Vec<u8>);
    fn take(from: &[u8]) -> Self;
}

impl Fixed for u16 {
    const SIZE: usize = 2;

    fn put(self, into: &mut Vec<u8>) {
        into.extend_from_slice(&self.to_le_bytes());
    }

    fn take(from: &[u8]) -> Self {
        from.first_chunk()
            .map_or(0, |bytes| Self::from_le_bytes(*bytes))
    }
}

impl Fixed for u32 {
    const SIZE: usize = 4;

    fn put(self, into: &mut Vec<u8>) {
        into.extend_from_slice(&self.to_le_bytes());
    }

    fn take(from: &[u8]) -> Self {
        from.first_chunk()
            .map_or(0, |bytes| Self::from_le_bytes(*bytes))
    }
}

pub(crate) fn write<T: Fixed>(file: &File, items: &[T], at: u64) -> io::Result<u64> {
    let mut bytes = Vec::with_capacity(items.len() * T::SIZE);
    for item in items {
        item.put(&mut bytes);
    }
    file.write_all_at(&bytes, at)?;
    Ok(bytes.len() as u64)
}

pub(crate) fn read<T: Fixed>(file: &File, at: u64, count: usize) -> Vec<T> {
    let mut bytes = vec![0; count * T::SIZE];
    if file.read_exact_at(&mut bytes, at).is_err() {
        return vec![T::default(); count];
    }
    bytes.chunks_exact(T::SIZE).map(T::take).collect()
}

pub(crate) struct Recent<T> {
    held: Mutex<Vec<(u64, Arc<Vec<T>>)>>,
}

impl<T> Default for Recent<T> {
    fn default() -> Self {
        Self {
            held: Mutex::new(Vec::new()),
        }
    }
}

impl<T> Recent<T> {
    pub fn get(&self, key: u64, load: impl FnOnce() -> Vec<T>) -> Arc<Vec<T>> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = held.iter().position(|(at, _)| *at == key) {
            let entry = held.remove(found);
            let items = entry.1.clone();
            held.push(entry);
            return items;
        }
        if held.len() >= PAGES {
            held.remove(0);
        }
        let items = Arc::new(load());
        held.push((key, items.clone()));
        items
    }

    pub fn forget(&self, keep: impl Fn(u64) -> bool) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.retain(|(key, _)| keep(*key));
    }
}

#[derive(Default)]
pub(crate) struct Column<T> {
    file: Option<File>,
    flushed: usize,
    tail: Vec<T>,
    recent: Recent<T>,
}

impl<T: Fixed> Column<T> {
    pub fn len(&self) -> usize {
        self.flushed + self.tail.len()
    }

    pub fn push(&mut self, item: T) {
        self.tail.push(item);
        if self.tail.len().is_multiple_of(PAGE) {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.file.is_none() {
            self.file = scratch().ok();
        }
        let Some(file) = &self.file else {
            return;
        };
        while self.tail.len() >= PAGE {
            let at = (self.flushed * T::SIZE) as u64;
            if write(file, &self.tail[..PAGE], at).is_err() {
                return;
            }
            self.tail.drain(..PAGE);
            self.flushed += PAGE;
        }
    }

    fn page(&self, number: usize) -> Arc<Vec<T>> {
        self.recent.get(number as u64, || match &self.file {
            Some(file) => read(file, (number * PAGE * T::SIZE) as u64, PAGE),
            None => vec![T::default(); PAGE],
        })
    }

    pub fn get(&self, at: usize) -> T {
        match at.checked_sub(self.flushed) {
            Some(at) => self.tail[at],
            None => self.page(at / PAGE)[at % PAGE],
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = T> + '_ {
        let pages = (0..self.flushed / PAGE).flat_map(|number| {
            let page = self.page(number);
            (0..PAGE).map(move |at| page[at])
        });
        pages.chain(self.tail.iter().copied())
    }

    pub fn truncate(&mut self, length: usize) {
        if length >= self.len() {
            return;
        }
        if let Some(kept) = length.checked_sub(self.flushed) {
            self.tail.truncate(kept);
            return;
        }
        let number = length / PAGE;
        let mut page = self.page(number).to_vec();
        page.truncate(length % PAGE);
        self.tail = page;
        self.flushed = number * PAGE;
        self.recent.forget(|held| held < number as u64);
    }

    pub fn partition_point(&self, before: impl Fn(T) -> bool) -> usize {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if before(self.get(middle)) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_longer_than_a_page_behaves_like_a_list() {
        let count = PAGE * 6 + 17;
        let mut column = Column::<u32>::default();
        for n in 0..count {
            column.push(n as u32);
        }
        assert_eq!(column.len(), count);
        assert!(column.tail.len() < PAGE);
        assert!(column.iter().eq(0..count as u32));
        for at in [0, PAGE - 1, PAGE, PAGE * 5 + 3, count - 1] {
            assert_eq!(column.get(at), at as u32);
        }
        assert_eq!(column.partition_point(|n| n < 40_000), 40_000);
        for keep in [count - 5, PAGE * 3 + 9, PAGE * 2, 1, 0] {
            column.truncate(keep);
            assert_eq!(column.len(), keep);
            assert!(column.iter().eq(0..keep as u32));
        }
        for n in 0..PAGE * 2 {
            column.push(n as u32 + 7);
        }
        assert_eq!(column.get(PAGE), PAGE as u32 + 7);
        assert_eq!(column.get(0), 7);
    }
}
