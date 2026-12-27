//! Segmented append-only storage for canonical Chronos events on Linux.

#![cfg(target_os = "linux")]

mod format;
mod index;

use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    iter::FusedIterator,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
};

use chronos_core::{Event, RecordingSequence, Timestamp};

use format::{
    HEADER_LEN, RECORD_LEN, Record, decode_record, event_record, header, invalid, seal_record,
    validate_header,
};

pub use index::{IndexedJournal, JournalQuery};

const LOCK_FILE: &str = ".chronos.lock";
const PENDING_SEGMENT: &str = ".chronos.pending";
const RECORDS_PER_WRITE: usize = 128;
pub type RecordingKey = (Timestamp, RecordingSequence);

struct JournalLock(File);

impl Drop for JournalLock {
    fn drop(&mut self) {
        // Release the lock even if a concurrent fork briefly inherited the fd.
        let _ = self.0.unlock();
    }
}

/// A single writer with explicit durable acknowledgments via [Self::sync].
pub struct JournalWriter {
    directory: PathBuf,
    directory_file: File,
    _lock: JournalLock,
    active: Option<ActiveSegment>,
    next_id: u64,
    limit: NonZeroU64,
    last_key: Option<RecordingKey>,
    recovered_tail_bytes: u64,
    poisoned: bool,
}

struct ActiveSegment {
    file: File,
    records: u64,
}

impl JournalWriter {
    /// Verify and reopen a journal in an existing directory, creating it lazily.
    /// A partial record at the end of the final unsealed segment is truncated.
    pub fn open(directory: impl AsRef<Path>, records_per_segment: NonZeroU64) -> io::Result<Self> {
        let directory = directory.as_ref();
        let directory_file = File::open(directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(LOCK_FILE))?;
        lock.try_lock().map_err(io::Error::from)?;
        let lock = JournalLock(lock);
        let next_id = segment_count(directory)?;
        let mut active = None;
        let mut last_key = None;
        let mut recovered_tail_bytes = 0;
        for id in 0..next_id {
            let path = segment_path(directory, id);
            let mut segment = SegmentScan::open(&path, id)?;
            while segment.next_event(&mut last_key)?.is_some() {}
            let final_segment = id + 1 == next_id;
            segment.verify_end(final_segment, true)?;
            if final_segment && segment.sealed {
                // A prior writer may have died after writing the seal but before
                // syncing it. Make it durable before a successor can be published.
                segment.file.get_ref().sync_all()?;
            }
            if final_segment && !segment.sealed {
                let file = OpenOptions::new().append(true).open(path)?;
                recovered_tail_bytes = segment.end - segment.offset;
                if recovered_tail_bytes != 0 {
                    file.set_len(segment.offset)?;
                    file.sync_all()?;
                }
                active = Some(ActiveSegment {
                    file,
                    records: segment.records,
                });
            }
        }
        // Also persist a rename that may have completed just before a prior process died.
        directory_file.sync_all()?;
        Ok(Self {
            directory: directory.to_owned(),
            directory_file,
            _lock: lock,
            active,
            next_id,
            limit: records_per_segment,
            last_key,
            recovered_tail_bytes,
            poisoned: false,
        })
    }

    pub fn recovered_tail_bytes(&self) -> u64 {
        self.recovered_tail_bytes
    }

    /// Append in strictly increasing recording-key order. Call [Self::sync] for
    /// a durable acknowledgment. An I/O failure requires reopening the writer.
    pub fn append(&mut self, event: &Event) -> io::Result<()> {
        self.check_usable()?;
        let key = event.header.recording_key();
        check_order(self.last_key, key)?;
        let result = self.append_record(event);
        if result.is_ok() {
            self.last_key = Some(key);
        } else {
            self.poisoned = true;
        }
        result
    }

    /// Append events in recording order, grouping writes within each segment.
    ///
    /// Invalid ordering rejects the entire batch before writing. On I/O failure,
    /// reopen the writer and inspect the recovered prefix before resuming.
    /// Call [Self::sync] for a durable acknowledgment.
    pub fn append_batch(&mut self, events: &[Event]) -> io::Result<()> {
        self.check_usable()?;
        let mut last = self.last_key;
        for event in events {
            let key = event.header.recording_key();
            check_order(last, key)?;
            last = Some(key);
        }
        let result = self.append_records(events);
        if result.is_ok() {
            self.last_key = last;
        } else {
            self.poisoned = true;
        }
        result
    }

    /// Acknowledge all preceding successful appends after synchronizing storage.
    pub fn sync(&mut self) -> io::Result<()> {
        self.check_usable()?;
        let result = self
            .active
            .as_ref()
            .map_or(Ok(()), |active| active.file.sync_all());
        self.poisoned = result.is_err();
        result
    }

    fn check_usable(&self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "reopen the journal after a write or sync failure",
            ));
        }
        Ok(())
    }

    fn append_record(&mut self, event: &Event) -> io::Result<()> {
        let active = self.segment_for_append()?;
        active.file.write_all(&event_record(event))?;
        active.records += 1;
        Ok(())
    }

    fn append_records(&mut self, mut events: &[Event]) -> io::Result<()> {
        let limit = self.limit.get();
        let mut buffer = [0; RECORDS_PER_WRITE * RECORD_LEN];
        while !events.is_empty() {
            let active = self.segment_for_append()?;
            let count = events
                .len()
                .min(RECORDS_PER_WRITE)
                .min(usize::try_from(limit - active.records).unwrap_or(usize::MAX));
            let (chunk, remaining) = events.split_at(count);
            let bytes = &mut buffer[..count * RECORD_LEN];
            for (output, event) in bytes.as_chunks_mut::<RECORD_LEN>().0.iter_mut().zip(chunk) {
                *output = event_record(event);
            }
            active.file.write_all(bytes)?;
            active.records += count as u64;
            events = remaining;
        }
        Ok(())
    }

    fn segment_for_append(&mut self) -> io::Result<&mut ActiveSegment> {
        if let Some(active) = &mut self.active
            && active.records >= self.limit.get()
        {
            active.file.write_all(&seal_record(active.records))?;
            active.file.sync_all()?;
            self.active = None;
        }
        if self.active.is_none() {
            self.active = Some(self.create_segment()?);
        }
        Ok(self.active.as_mut().expect("segment created above"))
    }

    fn create_segment(&mut self) -> io::Result<ActiveSegment> {
        let next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("segment IDs exhausted"))?;
        let pending = self.directory.join(PENDING_SEGMENT);
        match fs::remove_file(&pending) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .open(&pending)?;
        file.write_all(&header(self.next_id))?;
        file.sync_all()?;
        fs::rename(pending, segment_path(&self.directory, self.next_id))?;
        self.directory_file.sync_all()?;
        self.next_id = next_id;
        Ok(ActiveSegment { file, records: 0 })
    }
}

fn check_order(last: Option<RecordingKey>, key: RecordingKey) -> io::Result<()> {
    if last.is_some_and(|last| key <= last) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "journal recording key must increase",
        ));
    }
    Ok(())
}

/// A read-only stream over a journal with no active writer.
pub struct JournalReader {
    view: Arc<JournalView>,
    next_id: u64,
    current: Option<SegmentScan>,
    last_key: Option<RecordingKey>,
    failed: bool,
}

struct JournalView {
    directory: PathBuf,
    _lock: JournalLock,
    segment_count: u64,
}

impl JournalView {
    fn open(directory: &Path) -> io::Result<Arc<Self>> {
        let directory = directory.canonicalize()?;
        let lock = File::open(directory.join(LOCK_FILE))?;
        lock.try_lock_shared().map_err(io::Error::from)?;
        let lock = JournalLock(lock);
        Ok(Arc::new(Self {
            segment_count: segment_count(&directory)?,
            directory,
            _lock: lock,
        }))
    }

    fn segment(&self, id: u64) -> io::Result<SegmentScan> {
        SegmentScan::open(&segment_path(&self.directory, id), id)
    }
}

#[derive(Clone, Copy)]
struct Position {
    segment: u64,
    record: u64,
}

impl JournalReader {
    /// Open an initialized journal. Each iteration validates the data it reads.
    pub fn open(directory: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self::from_view(JournalView::open(directory.as_ref())?))
    }

    fn from_view(view: Arc<JournalView>) -> Self {
        Self {
            view,
            next_id: 0,
            current: None,
            last_key: None,
            failed: false,
        }
    }

    fn start_at(&mut self, position: Position) -> io::Result<()> {
        let mut segment = self.view.segment(position.segment)?;
        segment.seek_record(position.record)?;
        self.current = Some(segment);
        self.next_id = position.segment + 1;
        Ok(())
    }

    fn next_record(&mut self) -> io::Result<Option<(Position, Event)>> {
        loop {
            if let Some(segment) = &mut self.current {
                let position = Position {
                    segment: segment.id,
                    record: segment.records,
                };
                if let Some(event) = segment.next_event(&mut self.last_key)? {
                    return Ok(Some((position, event)));
                }
                segment.verify_end(self.next_id == self.view.segment_count, false)?;
                self.current = None;
            }
            if self.next_id == self.view.segment_count {
                return Ok(None);
            }
            self.current = Some(self.view.segment(self.next_id)?);
            self.next_id += 1;
        }
    }
}

impl Iterator for JournalReader {
    type Item = io::Result<Event>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let result = self.next_record();
        self.failed = result.is_err();
        result
            .map(|record| record.map(|(_, event)| event))
            .transpose()
    }
}

impl FusedIterator for JournalReader {}

struct SegmentScan {
    file: BufReader<File>,
    id: u64,
    offset: u64,
    end: u64,
    records: u64,
    sealed: bool,
}

impl SegmentScan {
    fn open(path: &Path, id: u64) -> io::Result<Self> {
        let file = File::open(path)?;
        let end = file.metadata()?.len();
        if end < HEADER_LEN as u64 {
            return Err(invalid(format!("segment {id} has an incomplete header")));
        }
        let mut file = BufReader::new(file);
        let mut bytes = [0; HEADER_LEN];
        file.read_exact(&mut bytes)?;
        validate_header(&bytes, id).map_err(|error| invalid(format!("segment {id}: {error}")))?;
        Ok(Self {
            file,
            id,
            offset: HEADER_LEN as u64,
            end,
            records: 0,
            sealed: false,
        })
    }

    fn seek_record(&mut self, record: u64) -> io::Result<()> {
        let offset = record
            .checked_mul(RECORD_LEN as u64)
            .and_then(|offset| offset.checked_add(HEADER_LEN as u64))
            .filter(|offset| *offset < self.end)
            .ok_or_else(|| self.corruption("invalid journal index position"))?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.offset = offset;
        self.records = record;
        Ok(())
    }

    fn next_event(&mut self, last_key: &mut Option<RecordingKey>) -> io::Result<Option<Event>> {
        if self.end - self.offset < RECORD_LEN as u64 {
            return Ok(None);
        }
        let mut bytes = [0; RECORD_LEN];
        self.file.read_exact(&mut bytes)?;
        let record = decode_record(&bytes).map_err(|error| self.corruption(error))?;
        match record {
            Record::Event(event) => {
                let key = event.header.recording_key();
                if last_key.is_some_and(|last| key <= last) {
                    return Err(self.corruption("recording key did not increase"));
                }
                *last_key = Some(key);
                self.offset += RECORD_LEN as u64;
                self.records += 1;
                Ok(Some(event))
            }
            Record::Seal(count) => {
                if count == 0
                    || count != self.records
                    || self.end - self.offset != RECORD_LEN as u64
                {
                    return Err(self.corruption("seal count mismatch or trailing bytes after seal"));
                }
                self.offset = self.end;
                self.sealed = true;
                Ok(None)
            }
        }
    }

    fn verify_end(&self, final_segment: bool, recover_tail: bool) -> io::Result<()> {
        if !final_segment && !self.sealed {
            return Err(self.corruption("segment is missing its seal"));
        }
        if self.offset != self.end && !recover_tail {
            return Err(
                self.corruption("incomplete final record, reopen with JournalWriter to recover")
            );
        }
        Ok(())
    }

    fn corruption(&self, message: impl std::fmt::Display) -> io::Error {
        invalid(format!(
            "segment {} at byte {}: {message}",
            self.id, self.offset
        ))
    }
}

fn segment_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("{id:020}.seg"))
}

fn segment_count(directory: &Path) -> io::Result<u64> {
    let mut count = 0;
    let mut highest = None;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let path = Path::new(&name);
        if !path.extension().is_some_and(|ext| ext == "seg") {
            continue;
        }
        let id: u64 = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .filter(|stem| stem.len() == 20 && stem.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|stem| stem.parse().ok())
            .ok_or_else(|| invalid(format!("invalid journal segment entry {name:?}")))?;
        if !entry.file_type()?.is_file() {
            return Err(invalid(format!(
                "journal segment is not a regular file: {name:?}"
            )));
        }
        highest = highest.max(Some(id));
        count += 1;
    }
    if highest.is_some_and(|id| id.checked_add(1) != Some(count)) {
        return Err(invalid("journal segment IDs are not contiguous from zero"));
    }
    Ok(count)
}
