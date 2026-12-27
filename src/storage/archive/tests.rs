//! Archive compaction coverage for bounded file selection and durable row preservation.
use super::{ArchiveWork, CompactionRequest, compact_export, export, migrate, publish, recover};
use crate::storage::quote;
use duckdb::{Connection, params};
use std::{
    path::Path,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

fn archived_rows(conn: &Connection, dir: &Path) -> Vec<(i64, i64, String)> {
    let paths = conn
        .prepare("SELECT path FROM archives ORDER BY path")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|path| format!("'{}'", quote(&dir.join(path.unwrap()).to_string_lossy())))
        .collect::<Vec<_>>()
        .join(",");
    conn.prepare(&format!(
        "SELECT id,event_time,message FROM read_parquet([{paths}]) ORDER BY id"
    ))
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .unwrap()
    .collect::<std::result::Result<Vec<_>, _>>()
    .unwrap()
}

#[test]
fn smaller_archives_compact_behind_large_singleton_within_limits() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Connection::open_in_memory().unwrap();
    migrate(&mut conn).unwrap();

    // Deterministic, poorly compressible text makes the first archive large
    // enough to fit alone but prevent any following input from joining it.
    let mut state = 1u64;
    let large_message: String = (0..32768)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect();

    let mut originals = Vec::new();
    for (index, time) in [10, 20, 21, 22, 1010].into_iter().enumerate() {
        let id = index as i64 + 1;
        conn.execute(
            "INSERT INTO events VALUES(?,'s',?,10,2,NULL,NULL,NULL,NULL,?,'{}')",
            params![id, time, if index == 0 { &large_message } else { "small" }],
        )
        .unwrap();
        conn.execute("UPDATE ingest_state SET next_id=?", params![id + 1])
            .unwrap();

        let file = export(&mut conn, dir.path(), time + 1).unwrap().unwrap();
        originals.push((file.path.clone(), file.bytes));
        publish(&mut conn, file).unwrap();
    }

    let before = archived_rows(&conn, dir.path());
    let max_bytes = originals[0].1;
    assert!(originals[1].1 + originals[2].1 < max_bytes);

    let cancelled = AtomicBool::new(false);
    let work = || ArchiveWork {
        cancelled: &cancelled,
        deadline: Instant::now() + Duration::from_secs(30),
        quota: None,
    };

    // The active partition contains three small files and one large file.
    // Closing it lets the three small files merge. Only an explicit
    // compaction should rewrite the large archive for so little new data.
    for (max_files, finish_before, expected) in [
        (4, Some(999), 0),
        (3, Some(999), 3),
        (4, Some(1000), 3),
        (4, None, 4),
    ] {
        let output = compact_export(
            &mut conn,
            CompactionRequest {
                dir: dir.path(),
                max_files,
                max_bytes: u64::MAX,
                partition_ms: 1000,
                finish_before,
                work: work(),
            },
        )
        .unwrap();
        assert_eq!(output.map_or(0, |file| file.replaced.len()), expected);
    }

    for max_files in [0, 1] {
        assert!(
            compact_export(
                &mut conn,
                CompactionRequest {
                    finish_before: None,
                    dir: dir.path(),
                    max_files,
                    max_bytes,
                    partition_ms: 1000,
                    work: work()
                }
            )
            .unwrap()
            .is_none()
        );
    }

    // Even the two smallest inputs cannot fit this budget.
    let smallest = originals.iter().map(|r| r.1).min().unwrap();
    assert!(
        compact_export(
            &mut conn,
            CompactionRequest {
                finish_before: None,
                dir: dir.path(),
                max_files: 10,
                max_bytes: smallest * 2 - 1,
                partition_ms: 1000,
                work: work()
            }
        )
        .unwrap()
        .is_none()
    );

    let file = compact_export(
        &mut conn,
        CompactionRequest {
            finish_before: None,
            dir: dir.path(),
            max_files: 2,
            max_bytes,
            partition_ms: 1000,
            work: work(),
        },
    )
    .unwrap()
    .expect("the smaller same-partition files must make progress");
    assert_eq!(file.replaced.len(), 2);
    assert!(!file.replaced.contains(&originals[0].0));
    assert!(!file.replaced.contains(&originals[4].0));

    let input_bytes: u64 = originals
        .iter()
        .filter(|(name, _)| file.replaced.contains(name))
        .map(|(_, bytes)| bytes)
        .sum();
    assert!(input_bytes <= max_bytes);
    assert_eq!(file.count, 2);
    publish(&mut conn, file).unwrap();
    assert_eq!(archived_rows(&conn, dir.path()), before);

    recover(&conn, dir.path()).unwrap();
    assert_eq!(archived_rows(&conn, dir.path()), before);

    let background = || CompactionRequest {
        dir: dir.path(),
        max_files: 4,
        max_bytes: u64::MAX,
        partition_ms: 1000,
        finish_before: Some(1000),
        work: work(),
    };
    let file = compact_export(&mut conn, background()).unwrap().unwrap();
    assert_eq!(file.count, 3);
    publish(&mut conn, file).unwrap();
    assert!(compact_export(&mut conn, background()).unwrap().is_none());
    assert_eq!(archived_rows(&conn, dir.path()), before);

    // With one-millisecond partitions, every remaining eligible input is
    // isolated; a merged file spanning partitions must also be skipped.
    assert!(
        compact_export(
            &mut conn,
            CompactionRequest {
                finish_before: None,
                dir: dir.path(),
                max_files: 10,
                max_bytes: u64::MAX,
                partition_ms: 1,
                work: work()
            }
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn background_compaction_prefers_a_full_group_over_a_late_arrival() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Connection::open_in_memory().unwrap();
    migrate(&mut conn).unwrap();
    let mut old_bytes = 0;
    for (i, time) in [10, 1010, 1011, 1012, 1013, 11].into_iter().enumerate() {
        let id = i as i64 + 1;
        conn.execute(
            "INSERT INTO events VALUES(?,'s',?,10,2,NULL,NULL,NULL,NULL,'msg','{}')",
            params![id, time],
        )
        .unwrap();
        conn.execute("UPDATE ingest_state SET next_id=?", params![id + 1])
            .unwrap();
        let file = export(&mut conn, dir.path(), time + 1).unwrap().unwrap();
        if time < 1000 {
            old_bytes += file.bytes;
        }
        publish(&mut conn, file).unwrap();
    }

    let cancelled = AtomicBool::new(false);
    let request = |finish_before, max_bytes| CompactionRequest {
        dir: dir.path(),
        max_files: 4,
        max_bytes,
        partition_ms: 1000,
        finish_before,
        work: ArchiveWork {
            cancelled: &cancelled,
            deadline: Instant::now() + Duration::from_secs(30),
            quota: None,
        },
    };
    // Explicit compaction keeps its oldest-first order. A background merge
    // also falls back to the older pair if the full group exceeds the budget.
    for limits in [request(None, u64::MAX), request(Some(1500), old_bytes)] {
        let file = compact_export(&mut conn, limits).unwrap().unwrap();
        assert_eq!((file.min, file.max, file.count), (10, 11, 2));
    }

    let before = archived_rows(&conn, dir.path());
    for expected in [(1010, 1013, 4), (10, 11, 2)] {
        let file = compact_export(&mut conn, request(Some(1500), u64::MAX))
            .unwrap()
            .unwrap();
        assert_eq!((file.min, file.max, file.count), expected);
        publish(&mut conn, file).unwrap();
    }
    assert_eq!(archived_rows(&conn, dir.path()), before);
}

#[test]
fn concurrent_artifact_drops_clean_abandoned_files_and_preserve_uncertain_commits() {
    let dir = tempfile::tempdir().unwrap();
    for preserve in [false, true] {
        let staged = super::StagedArchive::new(dir.path(), "archive.parquet".into());
        std::fs::write(&staged.final_path, b"data").unwrap();
        if !preserve {
            std::fs::write(&staged.temporary, b"staged").unwrap();
        }

        let barrier = std::sync::Barrier::new(2);
        let writer = staged.artifact.clone();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                if preserve {
                    writer.preserve();
                }
                barrier.wait();
                drop(writer);
            });
            barrier.wait();
            drop(staged.artifact);
        });
        assert_eq!(staged.final_path.exists(), preserve);
        assert!(!staged.temporary.exists());
    }
}

#[test]
fn recovery_checks_legacy_counts_before_cleaning_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Connection::open_in_memory().unwrap();
    migrate(&mut conn).unwrap();
    conn.execute_batch(
        "INSERT INTO events VALUES(1,'s',10,10,2,NULL,NULL,NULL,NULL,'msg','{}');
         UPDATE ingest_state SET next_id=2",
    )
    .unwrap();
    let file = export(&mut conn, dir.path(), 20).unwrap().unwrap();
    let path = dir.path().join(&file.path);
    publish(&mut conn, file).unwrap();
    conn.execute(
        "UPDATE archives SET min_id=NULL,file_bytes=NULL,row_count=2",
        [],
    )
    .unwrap();
    let orphan = dir.path().join("orphan.parquet");
    std::fs::write(&orphan, b"orphan").unwrap();
    let error = recover(&conn, dir.path()).unwrap_err();
    assert_eq!(error.kind, crate::model::ErrorKind::Integrity);
    assert!(orphan.exists());

    conn.execute("UPDATE archives SET row_count=1", []).unwrap();
    recover(&conn, dir.path()).unwrap();
    assert!(!orphan.exists());
    let bounds: (i64, u64) = conn
        .query_row("SELECT min_id,file_bytes FROM archives", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(bounds, (1, path.metadata().unwrap().len()));
}
