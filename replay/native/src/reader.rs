//! Reads a cut file front to back in bounded chunks, after checking its own SHA-256.
use crate::{
    codec,
    convert::{Footer, MAGIC},
    model::{Cut, R},
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
};

const CHUNK: usize = 1 << 20;
const SEAL: u64 = 32;
const TAIL: u64 = 8 + SEAL; // footer length, SHA-256 of everything before it

pub struct CutReader {
    file: File,
    buffer: Vec<u8>,
    at: usize,
    unread: u64, // entry bytes still in the file
    context: codec::Context,
    events: bool,
    deps: bool,
}

impl CutReader {
    /// `events` / `deps` say which optional sections to decode.
    pub fn open(path: &str, events: bool, deps: bool) -> R<(CutReader, Footer)> {
        let io = |e: std::io::Error| format!("cut file: {e}");
        let mut file = File::open(path).map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        let sealed = size.checked_sub(SEAL).filter(|n| *n >= MAGIC.len() as u64 + 8).ok_or("not a cut file")?;
        let mut head = [0; MAGIC.len()];
        file.read_exact(&mut head).map_err(io)?;
        if head != *MAGIC {
            return Err("not a cut file of this version".into());
        }
        let mut hash = Sha256::new();
        hash.update(head);
        let mut chunk = vec![0; CHUNK];
        let mut left = sealed - head.len() as u64;
        while left > 0 {
            let n = CHUNK.min(usize::try_from(left).unwrap_or(CHUNK));
            file.read_exact(&mut chunk[..n]).map_err(io)?;
            hash.update(&chunk[..n]);
            left -= n as u64;
        }
        let mut seal = [0; SEAL as usize];
        file.read_exact(&mut seal).map_err(io)?;
        if hash.finalize()[..] != seal {
            return Err("cut file SHA-256 mismatch".into());
        }
        file.seek(SeekFrom::Start(size - TAIL)).map_err(io)?;
        let mut length = [0; 8];
        file.read_exact(&mut length).map_err(io)?;
        let length = u64::from_le_bytes(length);
        let end = (size - TAIL).checked_sub(length).filter(|n| *n >= MAGIC.len() as u64).ok_or("cut file footer")?;
        file.seek(SeekFrom::Start(end)).map_err(io)?;
        let mut text = Vec::new();
        file.by_ref().take(length).read_to_end(&mut text).map_err(io)?;
        let footer = serde_json::from_slice(&text).map_err(|e| format!("cut file footer: {e}"))?;
        file.seek(SeekFrom::Start(MAGIC.len() as u64)).map_err(io)?;
        let unread = end - MAGIC.len() as u64;
        Ok((CutReader { file, buffer: Vec::new(), at: 0, unread, context: Default::default(), events, deps }, footer))
    }

    /// Make `n` bytes available at `at`; false when the entries end first.
    fn fill(&mut self, n: usize) -> R<bool> {
        let have = self.buffer.len() - self.at;
        if have >= n {
            return Ok(true);
        }
        self.buffer.drain(..self.at);
        self.at = 0;
        let want = ((n - have).max(CHUNK) as u64).min(self.unread);
        self.file.by_ref().take(want).read_to_end(&mut self.buffer).map_err(|e| format!("cut file: {e}"))?;
        if (self.buffer.len() - have) as u64 != want {
            return Err("cut file was truncated while open".into());
        }
        self.unread -= want;
        Ok(self.buffer.len() >= n)
    }

    pub fn read(&mut self) -> R<Option<Cut>> {
        if self.at == self.buffer.len() && self.unread == 0 {
            return Ok(None);
        }
        if !self.fill(4)? {
            return Err("cut file entry".into());
        }
        let length = u32::from_le_bytes(self.buffer[self.at..self.at + 4].try_into().unwrap()) as usize;
        self.at += 4;
        if !self.fill(length)? {
            return Err("cut file entry".into());
        }
        let mut entry = codec::G { b: &self.buffer[self.at..self.at + length], i: 0 };
        let cut = codec::read(&mut entry, &mut self.context, self.events, self.deps);
        if entry.i != length {
            return Err("cut file entry length".into());
        }
        self.at += length;
        Ok(Some(cut))
    }
}
