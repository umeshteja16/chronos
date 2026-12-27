use std::{
    io,
    iter::FusedIterator,
    num::{NonZeroU64, NonZeroUsize},
    ops::{Bound, RangeBounds},
    path::Path,
    sync::Arc,
};

use chronos_core::Event;

use super::{JournalReader, JournalView, Position, RecordingKey};

/// A verified read-only journal with an in-memory sparse recording-key index.
pub struct IndexedJournal {
    view: Arc<JournalView>,
    entries: Vec<(RecordingKey, Position)>,
}

impl IndexedJournal {
    /// Verify the entire journal and index one event per stride, starting at the
    /// first event. An index that would exceed the entry limit returns an error.
    pub fn open(
        directory: impl AsRef<Path>,
        stride: NonZeroU64,
        max_entries: NonZeroUsize,
    ) -> io::Result<Self> {
        let view = JournalView::open(directory.as_ref())?;
        let mut reader = JournalReader::from_view(Arc::clone(&view));
        let mut entries = Vec::new();
        let mut skip = 0;
        while let Some((position, event)) = reader.next_record()? {
            if skip != 0 {
                skip -= 1;
                continue;
            }
            if entries.len() == max_entries.get() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "journal index exceeds its entry limit",
                ));
            }
            entries.try_reserve(1).map_err(io::Error::other)?;
            entries.push((event.header.recording_key(), position));
            skip = stride.get() - 1;
        }
        Ok(Self { view, entries })
    }

    /// Seek to the last checkpoint at or before the lower bound and stream the range.
    /// The returned iterator retains the journal's shared lock.
    pub fn query(&self, range: impl RangeBounds<RecordingKey>) -> io::Result<JournalQuery> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        let mut reader = JournalReader::from_view(Arc::clone(&self.view));
        if let Bound::Included(key) | Bound::Excluded(key) = start {
            let index = self
                .entries
                .partition_point(|(checkpoint, _)| *checkpoint <= key);
            if index != 0 {
                reader.start_at(self.entries[index - 1].1)?;
            }
        }
        Ok(JournalQuery {
            reader,
            bounds: (start, end),
            done: false,
        })
    }
}

/// A streaming query in recording-key order.
pub struct JournalQuery {
    reader: JournalReader,
    bounds: (Bound<RecordingKey>, Bound<RecordingKey>),
    done: bool,
}

impl Iterator for JournalQuery {
    type Item = io::Result<Event>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        for event in self.reader.by_ref() {
            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    self.done = true;
                    return Some(Err(error));
                }
            };
            let key = event.header.recording_key();
            let past_end = match self.bounds.1 {
                Bound::Included(end) => key > end,
                Bound::Excluded(end) => key >= end,
                Bound::Unbounded => false,
            };
            if past_end {
                break;
            }
            if self.bounds.contains(&key) {
                return Some(Ok(event));
            }
        }
        self.done = true;
        None
    }
}

impl FusedIterator for JournalQuery {}
