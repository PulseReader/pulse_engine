use std::ops::Range;

use pulse_core::{FileInfo, Problem, Reader};

pub(crate) const PIECE: usize = if cfg!(test) { 4 * 1024 } else { 512 * 1024 };
pub(crate) const LARGE: u64 = if cfg!(test) {
    32 * 1024
} else {
    8 * 1024 * 1024
};
const LOOK: usize = 64;

pub(crate) fn pieces_at_once() -> usize {
    (rayon::current_num_threads() * 2).min(16)
}

fn after_newline(bytes: &[u8], from: usize) -> Option<usize> {
    let found = bytes.get(from..)?.iter().position(|byte| *byte == b'\n')?;
    Some(from + found + 1)
}

pub(crate) fn pieces(bytes: &[u8], begins: impl Fn(&[u8]) -> bool) -> Vec<Range<usize>> {
    let wanted = bytes.len().div_ceil(PIECE).clamp(1, pieces_at_once());
    let mut cuts = vec![0];
    for piece in 1..wanted {
        let last = cuts.last().copied().unwrap_or(0);
        let target = (bytes.len() / wanted * piece).max(last + 1);
        let mut start = after_newline(bytes, target - 1);
        for _ in 0..LOOK {
            let Some(at) = start.filter(|at| *at < bytes.len()) else {
                break;
            };
            let next = after_newline(bytes, at);
            if begins(&bytes[at..next.map_or(bytes.len(), |next| next - 1)]) {
                cuts.push(at);
                break;
            }
            start = next;
        }
    }
    cuts.push(bytes.len());
    cuts.windows(2).map(|pair| pair[0]..pair[1]).collect()
}

pub(crate) fn windows(
    reader: &mut dyn Reader,
    file: &FileInfo,
    from: u64,
    end: u64,
    mut with: impl FnMut(u64, &[u8]) -> Result<(), Problem>,
) -> Result<u64, Problem> {
    let mut buffer = vec![0; pieces_at_once() * PIECE];
    let (mut at, mut held) = (from, 0);
    loop {
        let room = end.saturating_sub(at).min(buffer.len() as u64) as usize;
        let mut more = false;
        while held < room {
            let read = reader.read(file, at + held as u64, &mut buffer[held..room])?;
            if read == 0 {
                break;
            }
            held += read;
            more = true;
        }
        let Some(last) = buffer[..held].iter().rposition(|byte| *byte == b'\n') else {
            return Ok(at);
        };
        let whole = last + 1;
        with(at, &buffer[..whole])?;
        buffer.copy_within(whole..held, 0);
        held -= whole;
        at += whole as u64;
        if !more {
            return Ok(at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pieces_cover_everything_and_start_only_where_a_record_does() {
        let text: String = (0..4_000)
            .map(|n| {
                if n % 5 == 0 {
                    format!("T {n}\n")
                } else {
                    format!("  at {n}\n")
                }
            })
            .collect();
        let found = pieces(text.as_bytes(), |line| line.starts_with(b"T "));
        assert!(found.len() > 1);
        assert_eq!(found[0].start, 0);
        assert_eq!(found[found.len() - 1].end, text.len());
        for pair in found.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
            assert!(text[pair[1].start..].starts_with("T "));
        }
        assert_eq!(pieces(text.as_bytes(), |_| false).len(), 1);
    }
}
