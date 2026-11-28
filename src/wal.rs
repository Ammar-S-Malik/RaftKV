//! Write-ahead log: an append-only file of checksummed records.
//!
//! The file starts with `MAGIC`, then holds records laid out as
//! `[len: u32 LE][crc32(len): u32 LE][crc32(payload): u32 LE][payload]`.
//! The length has a checksum of its own, so a damaged length is caught as
//! damage instead of being believed.
//!
//! On open, records are read until end of file. A crash can only cut off the
//! last write, which was never fsynced (and so never acknowledged): a final
//! record that runs past the end of the file or fails its checksum is that torn
//! write, so the file is truncated there and new records append cleanly after
//! the last good one.
//!
//! Zeros from some point to the end of the file count as torn too (after a
//! power cut, a file system can leave space it never wrote as zeros).
//!
//! A bad record with more data after it is something else: the disk corrupted a
//! write that was already fsynced. Dropping it and everything after would
//! quietly forget acknowledged entries and votes, so `open` refuses instead,
//! as etcd does. (The fix is to wipe that node's data directory and let it
//! catch up from the others.) That includes a damaged length: if any intact
//! record can be found after it, it isn't the torn end of the file.
//!
//! Files written by older versions have no `MAGIC` and an 8-byte header
//! (`[len][crc32(payload)]`) with no checksum on the length. They are still
//! read, the old way, and rewritten in the current format when opened.
//!
//! No record may be longer than `MAX_RECORD`; `append` and the rewrite
//! functions refuse one, rather than write a record `open` would reject.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// The first bytes of a log file in the current format.
pub const MAGIC: &[u8; 8] = b"RKVWAL2\n";
const HEADER: usize = 12;
/// The record header in files from older versions: no checksum on the length.
const LEGACY_HEADER: usize = 8;

pub struct Wal {
    file: Option<File>,
    path: PathBuf,
    size: u64,
}

/// Longest payload a record may have.
pub const MAX_RECORD: usize = 512 << 20;

fn frame(payload: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    if payload.len() > MAX_RECORD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("a {} byte record is over the {MAX_RECORD} byte limit", payload.len()),
        ));
    }
    let len = (payload.len() as u32).to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc32fast::hash(&len).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

fn u32_at(buf: &[u8], pos: usize) -> u32 {
    u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap())
}

/// What's at `pos` in a current-format file.
enum Found {
    /// An intact record, with its payload's range.
    Record(usize, usize),
    /// The header's own checksum fails (or it claims an impossible length).
    BadHeader,
    /// The header is intact but the payload runs past the end of the file.
    Short,
    /// The header is intact but the payload fails its checksum.
    BadPayload,
}

fn record_at(buf: &[u8], pos: usize) -> Found {
    let len_bytes = &buf[pos..pos + 4];
    let len = u32_at(buf, pos) as usize;
    if crc32fast::hash(len_bytes) != u32_at(buf, pos + 4) || len > MAX_RECORD {
        return Found::BadHeader;
    }
    let start = pos + HEADER;
    if len > buf.len() - start {
        return Found::Short;
    }
    if crc32fast::hash(&buf[start..start + len]) != u32_at(buf, pos + 8) {
        return Found::BadPayload;
    }
    Found::Record(start, start + len)
}

/// Whether an intact record starts anywhere after `pos`. Checking a header
/// is cheap, so this is one pass over the rest of the file.
fn intact_record_after(buf: &[u8], pos: usize) -> bool {
    (pos + 1..=buf.len().saturating_sub(HEADER)).any(|p| matches!(record_at(buf, p), Found::Record(..)))
}

fn corrupt(path: &Path, pos: usize, what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{}: {what} at byte {pos}, and intact records follow it; refusing to drop data that was already synced",
            path.display()
        ),
    )
}

/// Parse a current-format file (after `MAGIC`). Returns the records and
/// where the intact part of the file ends.
fn parse(path: &Path, buf: &[u8]) -> io::Result<(Vec<Vec<u8>>, usize)> {
    let mut records = Vec::new();
    let mut pos = MAGIC.len();
    while pos < buf.len() {
        if buf[pos..].iter().all(|&b| b == 0) || buf.len() - pos < HEADER {
            break; // Zeros to the end, or a header cut short: the torn last write.
        }
        match record_at(buf, pos) {
            Found::Record(start, end) => {
                records.push(buf[start..end].to_vec());
                pos = end;
            }
            Found::Short => break, // The torn last write.
            Found::BadPayload if pos + HEADER + u32_at(buf, pos) as usize == buf.len() => break, // Same.
            Found::BadPayload => return Err(corrupt(path, pos, "a record fails its checksum")),
            Found::BadHeader if !intact_record_after(buf, pos) => break, // Garbage at the end: torn.
            Found::BadHeader => return Err(corrupt(path, pos, "a record header is damaged")),
        }
    }
    Ok((records, pos))
}

/// Parse a file in the older format (no `MAGIC`, no checksum on lengths).
fn parse_legacy(path: &Path, buf: &[u8]) -> io::Result<(Vec<Vec<u8>>, usize)> {
    let mut records = Vec::new();
    let mut pos = 0usize;
    while buf.len() - pos >= LEGACY_HEADER {
        if buf[pos..].iter().all(|&b| b == 0) {
            break;
        }
        let len = u32_at(buf, pos) as usize;
        let crc = u32_at(buf, pos + 4);
        let left = buf.len() - pos - LEGACY_HEADER;
        if len > left {
            break;
        }
        let payload = &buf[pos + LEGACY_HEADER..pos + LEGACY_HEADER + len];
        if len > MAX_RECORD || crc32fast::hash(payload) != crc {
            if len == left {
                break;
            }
            return Err(corrupt(path, pos, "a record fails its checksum"));
        }
        records.push(payload.to_vec());
        pos += LEGACY_HEADER + len;
    }
    Ok((records, pos))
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
        let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        // A new file, or one whose first write (the magic) was torn.
        if buf.len() < MAGIC.len() && MAGIC.starts_with(&buf) {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
            return Ok((Wal { file: Some(file), path, size: MAGIC.len() as u64 }, Vec::new()));
        }
        let legacy = !buf.starts_with(MAGIC);
        let (records, pos) = if legacy { parse_legacy(&path, &buf)? } else { parse(&path, &buf)? };
        if legacy {
            // Rewrite it in the current format (atomically, as compaction does).
            let mut wal = Wal { file: Some(file), path, size: pos as u64 };
            wal.rewrite(&records)?;
            return Ok((wal, records));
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
        let mut rec = Vec::with_capacity(HEADER + payload.len().min(MAX_RECORD));
        frame(payload, &mut rec)?;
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
        let mut w = BufWriter::new(File::create(path)?);
        w.write_all(MAGIC)?;
        let mut size = MAGIC.len() as u64;
        let mut rec = Vec::new();
        for r in records {
            rec.clear();
            frame(r.as_ref(), &mut rec)?;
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
                frame(r.as_ref(), &mut buf)?;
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
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        std::env::temp_dir().join(format!("raftkv-wal-{name}-{}-{nanos}", std::process::id())).join("x.wal")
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
    fn corruption_before_the_end_is_refused_not_truncated() {
        let p = tmp_path("midcrc");
        {
            let (mut w, _) = Wal::open(&p).unwrap();
            for r in [b"one".as_slice(), b"two", b"three"] {
                w.append(r).unwrap();
            }
            w.sync().unwrap();
        }
        // Flip a byte inside the second record: synced data after it must not be dropped.
        let mut bytes = std::fs::read(&p).unwrap();
        bytes[MAGIC.len() + HEADER + 3 + HEADER] ^= 0xFF;
        std::fs::write(&p, &bytes).unwrap();
        let err = Wal::open(&p).err().expect("open must refuse a corrupt log");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&p).unwrap(), bytes, "the file must be left as it was");
    }

    #[test]
    fn zeros_at_the_end_are_a_torn_write() {
        let p = tmp_path("zeros");
        {
            let (mut w, _) = Wal::open(&p).unwrap();
            w.append(b"one").unwrap();
            w.sync().unwrap();
        }
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&[0u8; 4096]).unwrap();
        drop(f);
        let (_, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"one".to_vec()]);
        assert_eq!(std::fs::metadata(&p).unwrap().len(), (MAGIC.len() + HEADER + 3) as u64, "zeros truncated");
    }

    /// A damaged length in the middle of the file must not pass for the
    /// torn end of it: that would silently drop the synced records after it.
    #[test]
    fn damaged_length_before_the_end_is_refused_not_truncated() {
        let p = tmp_path("midlen");
        {
            let (mut w, _) = Wal::open(&p).unwrap();
            for r in [b"one".as_slice(), b"two", b"three"] {
                w.append(r).unwrap();
            }
            w.sync().unwrap();
        }
        // Make the second record claim to be far longer than the file.
        let mut bytes = std::fs::read(&p).unwrap();
        bytes[MAGIC.len() + HEADER + 3 + 2] = 0x7F;
        std::fs::write(&p, &bytes).unwrap();
        let err = Wal::open(&p).err().expect("open must refuse a damaged length");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&p).unwrap(), bytes, "the file must be left as it was");
    }

    #[test]
    fn garbage_header_at_the_end_is_a_torn_write() {
        let p = tmp_path("garbage");
        {
            let (mut w, _) = Wal::open(&p).unwrap();
            w.append(b"one").unwrap();
            w.sync().unwrap();
        }
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&[0xAB; 40]).unwrap();
        drop(f);
        let (_, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"one".to_vec()]);
        assert_eq!(std::fs::metadata(&p).unwrap().len(), (MAGIC.len() + HEADER + 3) as u64);
    }

    /// A file from an older version (no magic, 8-byte headers) still opens,
    /// torn tail and all, and comes back in the current format.
    #[test]
    fn legacy_files_are_read_and_upgraded() {
        let p = tmp_path("legacy");
        let mut old = Vec::new();
        for r in [b"one".as_slice(), b"two"] {
            old.extend_from_slice(&(r.len() as u32).to_le_bytes());
            old.extend_from_slice(&crc32fast::hash(r).to_le_bytes());
            old.extend_from_slice(r);
        }
        old.extend_from_slice(&[9, 0, 0, 0, 1, 2]); // A torn last write.
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, &old).unwrap();
        let (mut w, recs) = Wal::open(&p).unwrap();
        assert_eq!(recs, vec![b"one".to_vec(), b"two".to_vec()]);
        w.append(b"three").unwrap();
        w.sync().unwrap();
        drop(w);
        assert!(std::fs::read(&p).unwrap().starts_with(MAGIC));
        assert_eq!(Wal::open(&p).unwrap().1.len(), 3);
    }

    #[test]
    fn oversized_records_are_refused_on_write() {
        let p = tmp_path("big");
        let (mut w, _) = Wal::open(&p).unwrap();
        let big = vec![0u8; MAX_RECORD + 1];
        assert_eq!(w.append(&big).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(w.rewrite([big.as_slice()]).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        // Nothing was written, and the log still works.
        w.append(b"ok").unwrap();
        w.sync().unwrap();
        drop(w);
        assert_eq!(Wal::open(&p).unwrap().1, vec![b"ok".to_vec()]);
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
