#![cfg(target_os = "linux")]

use std::{
    fs::{self, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    num::{NonZeroU64, NonZeroUsize},
    ops::Bound,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use chronos_core::{
    Event, EventHeader, EventKind, ExchangeId, InstrumentId, LevelUpdate, Price, Quantity,
    RecordingSequence, Side, SourceSequence, Timestamp, Trade, TradeId,
};
use chronos_journal::{IndexedJournal, JournalReader, JournalWriter};
use tempfile::tempdir;

const HEADER_BYTES: usize = 24;
const RECORD_BYTES: usize = 80;

fn event(time: u64, sequence: u64) -> Event {
    let price = Price::from_atoms(1234);
    let quantity = Quantity::from_atoms(8);
    let kind = if sequence.is_multiple_of(2) {
        EventKind::Trade(Trade::new(TradeId(sequence), None, price, quantity).unwrap())
    } else {
        EventKind::LevelUpdate(LevelUpdate::new(Side::Buy, price, quantity).unwrap())
    };
    Event {
        header: EventHeader {
            exchange: ExchangeId(7),
            instrument: InstrumentId(42),
            exchange_time: Timestamp(9),
            receive_time: Timestamp(time),
            recording_sequence: RecordingSequence(sequence),
            source_sequence: Some(SourceSequence(98)),
        },
        kind,
    }
}

fn writer(directory: &Path, limit: u64) -> JournalWriter {
    JournalWriter::open(directory, NonZeroU64::new(limit).unwrap()).unwrap()
}

fn segment(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("{id:020}.seg"))
}

fn read_all(directory: &Path) -> io::Result<Vec<Event>> {
    JournalReader::open(directory)?.collect()
}

#[test]
fn batch_append_matches_single_writes_across_chunks_and_rotation() {
    let batch_dir = tempdir().unwrap();
    let single_dir = tempdir().unwrap();
    let events: Vec<_> = (1..=351)
        .map(|sequence| event(sequence / 3, sequence))
        .collect();
    let mut batch = writer(batch_dir.path(), 150);
    let mut single = writer(single_dir.path(), 150);

    batch.append_batch(&[]).unwrap();
    assert!(!segment(batch_dir.path(), 0).exists());
    batch.append(&events[0]).unwrap();
    let invalid = [events[1], events[0]];
    assert_eq!(
        batch.append_batch(&invalid).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    batch.append_batch(&events[1..350]).unwrap();
    batch.append(&events[350]).unwrap();
    batch.sync().unwrap();
    drop(batch);
    for event in &events {
        single.append(event).unwrap();
    }
    single.sync().unwrap();
    drop(single);

    assert_eq!(read_all(batch_dir.path()).unwrap(), events);
    for id in 0..3 {
        assert_eq!(
            fs::read(segment(batch_dir.path(), id)).unwrap(),
            fs::read(segment(single_dir.path(), id)).unwrap()
        );
    }
    let mut reopened = writer(batch_dir.path(), 150);
    assert_eq!(
        reopened.append_batch(&events[350..]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    reopened.append_batch(&[event(200, 352)]).unwrap();
    reopened.sync().unwrap();
    drop(reopened);
    assert_eq!(
        read_all(batch_dir.path()).unwrap().last(),
        Some(&event(200, 352))
    );
}

#[test]
fn sparse_queries_match_the_sequential_reader_across_segments_and_time_ties() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let mut journal = writer(path, 3);
    let events = [
        event(10, 1),
        event(10, 2),
        event(11, 3),
        event(11, 4),
        event(11, 5),
        event(12, 6),
        event(13, 7),
        event(u64::MAX, u64::MAX),
    ];
    for event in &events {
        journal.append(event).unwrap();
    }
    journal.sync().unwrap();
    drop(journal);

    // The second checkpoint is inside segment one and is also inside a time tie.
    let index = IndexedJournal::open(
        path,
        NonZeroU64::new(4).unwrap(),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();
    let key = |i: usize| events[i].header.recording_key();
    let bounds = std::iter::once(Bound::Unbounded)
        .chain(events.iter().flat_map(|event| {
            let key = event.header.recording_key();
            [Bound::Included(key), Bound::Excluded(key)]
        }))
        .collect::<Vec<_>>();
    let all = read_all(path).unwrap();
    for &start in &bounds {
        for &end in &bounds {
            let range = (start, end);
            use std::ops::RangeBounds;
            let expected = all
                .iter()
                .copied()
                .filter(|event| range.contains(&event.header.recording_key()));
            let mut query = index.query(range).unwrap();
            assert!(query.by_ref().map(Result::unwrap).eq(expected), "{range:?}");
            assert!(query.next().is_none());
        }
    }
    let query = index.query(key(4)..=key(7)).unwrap();
    drop(index);
    assert_eq!(
        JournalWriter::open(path, NonZeroU64::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(query.collect::<io::Result<Vec<_>>>().unwrap(), events[4..]);
    drop(writer(path, 3));
}

#[test]
fn index_open_validates_skipped_records_and_enforces_its_entry_budget() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    drop(writer(path, 4));
    let empty = IndexedJournal::open(path, NonZeroU64::MIN, NonZeroUsize::MIN).unwrap();
    assert!(empty.query(..).unwrap().next().is_none());
    drop(empty);

    let mut journal = writer(path, 4);
    journal.append(&event(10, 1)).unwrap();
    journal.append(&event(11, 2)).unwrap();
    journal.sync().unwrap();
    drop(journal);
    assert_eq!(
        IndexedJournal::open(path, NonZeroU64::MIN, NonZeroUsize::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    let path_to_segment = segment(path, 0);
    let mut corrupted = fs::read(&path_to_segment).unwrap();
    corrupted[HEADER_BYTES + RECORD_BYTES + 10] ^= 1;
    fs::write(path_to_segment, corrupted).unwrap();
    assert_eq!(
        IndexedJournal::open(path, NonZeroU64::new(4).unwrap(), NonZeroUsize::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn rotates_streams_and_resumes_across_reopens() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let expected = [
        event(10, 1),
        event(10, 2),
        event(11, 3),
        event(12, 4),
        event(12, 5),
    ];
    let mut journal = writer(path, 2);
    for event in &expected[..3] {
        journal.append(event).unwrap();
    }
    journal.sync().unwrap();
    drop(journal);
    assert_eq!(
        fs::metadata(segment(path, 0)).unwrap().len(),
        (HEADER_BYTES + 3 * RECORD_BYTES) as u64
    );
    assert_eq!(
        fs::metadata(segment(path, 1)).unwrap().len(),
        (HEADER_BYTES + RECORD_BYTES) as u64
    );
    assert_eq!(read_all(path).unwrap(), expected[..3]);

    let mut journal = writer(path, 2);
    assert_eq!(journal.recovered_tail_bytes(), 0);
    for event in &expected[3..] {
        journal.append(event).unwrap();
    }
    journal.sync().unwrap();
    drop(journal);
    assert!(segment(path, 2).is_file());
    assert_eq!(read_all(path).unwrap(), expected);
}

#[test]
fn enforces_recording_order_without_poisoning_writer() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let first = event(10, 2);
    let mut journal = writer(path, 1);
    journal.append(&first).unwrap();
    journal.sync().unwrap();
    drop(journal);

    let mut journal = writer(path, 1);
    for old in [event(9, 100), event(10, 1), first] {
        assert_eq!(
            journal.append(&old).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
    let next = event(10, 3);
    journal.append(&next).unwrap();
    journal.sync().unwrap();
    drop(journal);
    assert_eq!(read_all(path).unwrap(), [first, next]);
}

#[test]
fn readers_share_a_lock_and_exclude_the_writer() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let journal = writer(path, 1);
    assert_eq!(
        JournalWriter::open(path, NonZeroU64::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        JournalReader::open(path).err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(journal);

    let mut first = JournalReader::open(path).unwrap();
    let second = JournalReader::open(path).unwrap();
    assert!(first.next().is_none());
    drop(first);
    assert_eq!(
        JournalWriter::open(path, NonZeroU64::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drop(second);
    drop(writer(path, 1));
}

#[test]
fn rejects_corrupt_headers_complete_records_and_seals_without_modifying_files() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let mut journal = writer(path, 1);
    journal.append_batch(&[event(10, 1), event(11, 2)]).unwrap();
    journal.sync().unwrap();
    drop(journal);
    for id in 0..2 {
        let file = segment(path, id);
        let original = fs::read(&file).unwrap();
        for offset in 0..original.len() {
            let mut corrupted = original.clone();
            corrupted[offset] ^= 1 << (offset % 8);
            fs::write(&file, &corrupted).unwrap();
            assert_invalid_journal(path);
            assert_eq!(
                fs::read(&file).unwrap(),
                corrupted,
                "segment {id}, byte {offset}"
            );
        }
        fs::write(&file, original).unwrap();
    }
}

#[test]
fn recovers_every_short_final_slot_and_rejects_bytes_after_a_seal() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let events = [event(10, 1), event(11, 2)];
    let mut journal = writer(path, 1);
    journal.append_batch(&events).unwrap();
    journal.sync().unwrap();
    drop(journal);

    let historical = segment(path, 0);
    let sealed = fs::read(&historical).unwrap();
    let active = segment(path, 1);
    let final_record = fs::read(&active).unwrap();
    for partial in 1..RECORD_BYTES {
        let short_tail = &final_record[..HEADER_BYTES + partial];
        fs::write(&active, short_tail).unwrap();
        assert_eq!(
            read_all(path).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let reopened = writer(path, 1);
        assert_eq!(reopened.recovered_tail_bytes(), partial as u64);
        drop(reopened);
        assert_eq!(fs::read(&active).unwrap(), final_record[..HEADER_BYTES]);
        assert_eq!(read_all(path).unwrap(), events[..1]);

        let trailing_bytes = [
            &sealed[..],
            &final_record[HEADER_BYTES..HEADER_BYTES + partial],
        ]
        .concat();
        fs::write(&historical, &trailing_bytes).unwrap();
        assert_invalid_journal(path);
        assert_eq!(fs::read(&historical).unwrap(), trailing_bytes);
        fs::write(&historical, &sealed).unwrap();
    }
}

fn assert_invalid_journal(path: &Path) {
    assert_eq!(
        read_all(path).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        IndexedJournal::open(path, NonZeroU64::MIN, NonZeroUsize::new(2).unwrap())
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        JournalWriter::open(path, NonZeroU64::MIN)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn missing_segments_and_shortened_historical_segments_fail_verification() {
    for delete in [false, true] {
        let directory = tempdir().unwrap();
        let path = directory.path();
        let mut journal = writer(path, 1);
        journal.append(&event(10, 1)).unwrap();
        journal.append(&event(11, 2)).unwrap();
        journal.sync().unwrap();
        drop(journal);

        let historical = segment(path, 0);
        if delete {
            fs::remove_file(historical).unwrap();
        } else {
            OpenOptions::new()
                .write(true)
                .open(historical)
                .unwrap()
                .set_len((HEADER_BYTES + RECORD_BYTES) as u64)
                .unwrap();
        }
        assert_eq!(
            read_all(path).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            JournalWriter::open(path, NonZeroU64::MIN)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[test]
fn restarts_rotation_after_an_unpublished_successor() {
    let directory = tempdir().unwrap();
    let path = directory.path();
    let first = event(10, 1);
    let second = event(11, 2);
    let mut journal = writer(path, 1);
    journal.append(&first).unwrap();
    journal.sync().unwrap();
    journal.append(&second).unwrap();
    drop(journal);

    // Recreate the on-disk state after sealing segment zero and dying while
    // writing the temporary header of its successor.
    fs::remove_file(segment(path, 1)).unwrap();
    fs::write(path.join(".chronos.pending"), b"CHRO").unwrap();
    assert_eq!(read_all(path).unwrap(), [first]);
    let mut journal = writer(path, 1);
    journal.append(&second).unwrap();
    journal.sync().unwrap();
    drop(journal);
    assert!(!path.join(".chronos.pending").exists());
    assert_eq!(read_all(path).unwrap(), [first, second]);
}

#[test]
fn killed_batch_writer_recovers_the_complete_prefix_after_a_short_write() {
    const CHILD_DIRECTORY: &str = "CHRONOS_JOURNAL_TEST_CHILD_DIR";
    const READY: &str = "chronos-journal-partial-record-written";
    const PARTIAL_BYTES: usize = 17;
    const LIMIT: u64 = 4;
    let events = (1..=8)
        .map(|sequence| event(sequence / 3, sequence))
        .collect::<Vec<_>>();
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        let path = Path::new(&directory);
        let mut journal = writer(path, LIMIT);
        journal.append_batch(&events[..5]).unwrap();
        journal.sync().unwrap();

        limit_child_file_size((HEADER_BYTES + 2 * RECORD_BYTES + PARTIAL_BYTES) as u64);
        let error = journal.append_batch(&events[5..]).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EFBIG));
        assert_eq!(
            journal.append(&events[6]).unwrap_err().kind(),
            io::ErrorKind::Other
        );
        assert_eq!(
            journal.append_batch(&events[6..]).unwrap_err().kind(),
            io::ErrorKind::Other
        );
        assert_eq!(journal.sync().unwrap_err().kind(), io::ErrorKind::Other);
        println!("{READY}");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }

    let directory = tempdir().unwrap();
    let path = directory.path();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "killed_batch_writer_recovers_the_complete_prefix_after_a_short_write",
            "--nocapture",
        ])
        .env(CHILD_DIRECTORY, path)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let ready = BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        .any(|line| line == READY);
    let kill = child.kill();
    let status = child.wait().unwrap();
    assert!(ready, "child did not reach the partial write");
    kill.unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(9));

    assert_eq!(
        read_all(path).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let journal = writer(path, LIMIT);
    assert_eq!(journal.recovered_tail_bytes(), PARTIAL_BYTES as u64);
    assert_eq!(
        fs::metadata(segment(path, 1)).unwrap().len(),
        (HEADER_BYTES + 2 * RECORD_BYTES) as u64
    );
    drop(journal);
    assert_eq!(read_all(path).unwrap(), events[..6]);
    let mut journal = writer(path, LIMIT);
    assert_eq!(journal.recovered_tail_bytes(), 0);
    journal.append_batch(&events[6..]).unwrap();
    journal.sync().unwrap();
    drop(journal);
    assert_eq!(read_all(path).unwrap(), events);
}

#[allow(unsafe_code)]
fn limit_child_file_size(bytes: u64) {
    let limit = libc::rlimit {
        rlim_cur: bytes as libc::rlim_t,
        rlim_max: bytes as libc::rlim_t,
    };
    // The subprocess owns its signal disposition and limit. The pointer is
    // valid for the syscall. Ignoring SIGXFSZ lets the writer observe EFBIG.
    unsafe {
        assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
        assert_eq!(
            libc::setrlimit(libc::RLIMIT_FSIZE, &limit),
            0,
            "{}",
            io::Error::last_os_error()
        );
    }
}
