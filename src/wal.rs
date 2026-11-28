//! Write-ahead log: an append-only file of checksummed records.
//!
//! Record layout: `[len: u32 LE][crc32(payload): u32 LE][payload]`.
//!
//! On open, records are read until end of file or until the first record that is
//! incomplete or fails its checksum. That can only be a write that was cut off by a
//! crash before it was fsynced (and so was never acknowledged), so the file is
//! truncated there and new records append cleanly after the last good one.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const HEADER: usize = 8;
const MAX_RECORD: usize = 512 << 20;

pub struct Wal {
    file: Option<File>,
    path: PathBuf,
    size: u64,
}

fn frame(payload: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    out.extend_from_slice(payload);
}

impl Wal {
    /// Open (or create) the log and return every intact record in it.
    pub fn open(path: impl AsRef<Path>) -> io::Result<(Wal, Vec<Vec<u8>>)> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        let mut records = Vec::new();
        let mut pos = 0usize;
        while buf.len() - pos >= HEADER {
            let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
            if len > MAX_RECORD || buf.len() - pos - HEADER < len {
                break;
            }
            let payload = &buf[pos + HEADER..pos + HEADER + len];
            if crc32fast::hash(payload) != crc {
                break;
            }
            records.push(payload.to_vec());
            pos += HEADER + len;
        }
        if pos != buf.len() {
            // Torn tail from a crash: drop it.
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(pos as u64))?;
        Ok((Wal { file: Some(file), path, size: pos as u64 }, records))
    }

    fn file(&mut self) -> &mut File {
        self.file.as_mut().expect("wal file is open")
    }

    /// Append a record. It is not durable until `sync` returns.
    pub fn append(&mut self, payload: &[u8]) -> io::Result<()> {
        let mut rec = Vec::with_capacity(HEADER + payload.len());
        frame(payload, &mut rec);
        self.file().write_all(&rec)?;
        self.size += rec.len() as u64;
        Ok(())
    }

    /// fsync: once this returns, every appended record survives a crash or power loss.
    pub fn sync(&mut self) -> io::Result<()> {
        self.file().sync_data()
    }

    /// Current size of the log file in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Atomically replace the whole log with `records` (used by log compaction).
    /// Writes a temp file, fsyncs it, then renames it over the old log.
    pub fn rewrite<I, R>(&mut self, records: I) -> io::Result<()>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[u8]>,
    {
        let tmp = self.temp_path();
        let size = Wal::write_file(&tmp, records)?;
        self.replace_with(&tmp, size, std::iter::empty::<&[u8]>())
    }

    /// Where a replacement log is built before it's renamed over this one.
    pub fn temp_path(&self) -> PathBuf {
        self.path.with_extension("tmp")
    }

    /// Write `records` to a new file at `path` and fsync it. Returns its size.
    /// Touches nothing else, so it can run on another thread while this log
    /// keeps taking appends.
    pub fn write_file<I, R>(path: &Path, records: I) -> io::Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[u8]>,
    {
        let mut size = 0u64;
        let mut w = BufWriter::new(File::create(path)?);
        let mut rec = Vec::new();
        for r in records {
            rec.clear();
            frame(r.as_ref(), &mut rec);
            w.write_all(&rec)?;
            size += rec.len() as u64;
        }
        let f = w.into_inner().map_err(|e| e.into_error())?;
        f.sync_all()?;
        Ok(size)
    }

    /// Finish a replacement built with `write_file`: append `tail` (records
    /// that reached this log while the new file was being written), fsync, and
    /// rename it over this log. A crash at any point leaves either the old log
    /// or the complete new one.
    pub fn replace_with<I, R>(&mut self, tmp: &Path, size: u64, tail: I) -> io::Result<()>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[u8]>,
    {
        let mut size = size;
        {
            let mut f = OpenOptions::new().append(true).open(tmp)?;
            let mut buf = Vec::new();
            for r in tail {
                frame(r.as_ref(), &mut buf);
            }
            if !buf.is_empty() {
                f.write_all(&buf)?;
                f.sync_all()?;
                size += buf.len() as u64;
            }
        }
        // Close the old handle first so the rename can replace it on every platform.
        self.file = None;
        std::fs::rename(tmp, &self.path)?;
        #[cfg(unix)]
        if let Some(dir) = self.path.parent() {
            File::open(dir)?.sync_all()?;
        }
        let mut file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        file.seek(SeekFrom::End(0))?;
        self.file = Some(file);
        self.size = size;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_path(name: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir()
            .join(format!("raftkv-wal-{name}-{}-{nanos}", std::process::id()))
            .join("x.wal")
    }

    #[test]
    fn roundtrip_and_torn_tail() {
        let p = tmp_path("torn");
        {
            let (mut w, recs) = Wal::open(&p).unwrap();
            assert!(recs.is_empty());
            w.append(b"one").unwrap();
            w.append(b"two").unwrap();
            w.sync().unwrap();
        }
        // Simulate a torn write: a header promising 100 bytes, followed by only 3.
        {
            let mut f = OpenOptions::new().append(true).open(&p).unwrap();
            f.write_all(&100u32.to_le_bytes()).unwrap();
            f.write_all(&0u32.to_le_bytes()).unwrap();
            f.write_all(b"abc").unwrap();
        }
        let (mut w, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"one".to_vec(), b"two".to_vec()]);
        w.append(b"three").unwrap();
        w.sync().unwrap();
        drop(w);
        let (_, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs.len(), 3);
    }

    #[test]
    fn corrupted_record_is_dropped() {
        let p = tmp_path("crc");
        {
            let (mut w, _) = Wal::open(&p).unwrap();
            w.append(b"good").unwrap();
            w.append(b"bad!").unwrap();
            w.sync().unwrap();
        }
        // Flip a byte in the second record's payload.
        let mut bytes = std::fs::read(&p).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&p, &bytes).unwrap();
        let (_, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"good".to_vec()]);
    }

    #[test]
    fn rewrite_replaces_contents() {
        let p = tmp_path("rewrite");
        let (mut w, _) = Wal::open(&p).unwrap();
        for i in 0..10 {
            w.append(format!("r{i}").as_bytes()).unwrap();
        }
        w.rewrite([b"snap".as_slice()]).unwrap();
        w.append(b"after").unwrap();
        w.sync().unwrap();
        drop(w);
        let (_, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"snap".to_vec(), b"after".to_vec()]);
    }
}
