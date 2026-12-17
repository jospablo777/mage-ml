//! PostgreSQL change data capture source: logical replication with pgoutput, as MageML's
//! Python source reads it, with its settings and its messages.
//!
//! Each changed row reaches the blocks as a JSON object of its columns and `_mage_operation`
//! (insert, update or delete), `_mage_schema`, `_mage_table`, `_mage_lsn`, `_mage_commit_time`
//! and, for deletes, `_mage_deleted_at`. Values keep their types: integers and numerics as
//! JSON numbers with every digit, booleans, json and jsonb as JSON, arrays as JSON arrays,
//! timestamps as ISO 8601 text in UTC, bytea as base64, the rest as PostgreSQL writes it. A
//! delete has the key columns only, unless the table has REPLICA IDENTITY FULL; a primary key
//! that changes is a delete of the old key and then the update. A large value an update did
//! not change is not in the log; it is read from the table by key.
//!
//! The replication slot holds the position: once every sink took a batch, the end of the last
//! transaction whose changes are all in it is confirmed to the server, so a restarted service
//! continues after it, on any machine. Changes of a transaction that was partly handled come
//! again. While the stream reads nothing of interest, the slot follows the server's log, so it
//! does not keep the log of other tables' changes.
//!
//! Settings: `host`, `port`, `database`, `user`, `password`, `replication_slot`
//! (`mage_slot`), `publication_name` (`mage_pub`), `tables` (schema.table; without them every
//! table of the publication), `create_slot` (the slot and the publication when missing;
//! `true`), `start_lsn` (where a new slot starts), `connect_timeout`, `sslmode`,
//! `sslrootcert`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use mage_stream_ports::check::ConnectionReport;
use mage_stream_ports::{
    AckKind, AssignmentEpoch, Batcher, BoxFuture, Commit, CommitOutcome, ConnectorError,
    CopyProgress, Envelope, PartitionId, Position, Source, SourceCapabilities, SourceEvent,
    TableCopy,
};
use serde_json::Value;
use tokio_postgres::{Client, Config, SimpleQueryMessage};

use crate::replication::{
    POSTGRES_EPOCH_MICROS, Replicated, Replication, Target, identifier, parse_lsn,
};
use crate::{classify, flag, text, tls, tls_mode};

const PARTITION: PartitionId = PartitionId(0);
/// How often the server hears where the stream is, also while it is paused. The server drops
/// a connection it has not heard from in `wal_sender_timeout` (60 seconds by default).
const STATUS_EVERY: Duration = Duration::from_secs(10);
/// How often a source that keeps losing its connection says so.
const LOST_LOG_EVERY: Duration = Duration::from_secs(30);
/// How often an idle source asks whether it is caught up ([`Source::caught_up`]).
const PROBE_EVERY: Duration = Duration::from_secs(1);
/// How long the probe's query may take: on a connection that is gone it waited without end,
/// and the source with it (I-782).
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the replication connection may send nothing before it is taken as lost; half of
/// it in, the server is asked for a keepalive. TCP keepalives notice a server or network that
/// is gone; this catches what keeps the connection open while nothing passes (a proxy or a
/// middlebox that stopped forwarding). Generous, as a server decoding a large transaction
/// can be quiet for minutes. `MAGE_PG_REPLICATION_SILENCE_SECONDS` sets it.
fn replication_silence() -> Duration {
    std::env::var("MAGE_PG_REPLICATION_SILENCE_SECONDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|s| *s > 0)
        .map_or(Duration::from_secs(300), Duration::from_secs)
}
/// A commit takes its time before its record is flushed: a caught-up time is moved back by
/// this much, so a transaction committing at the probe is never counted as read.
const CAUGHT_UP_MARGIN_MICROS: i64 = 1_000_000;

pub use mage_stream_ports::BatchLimits;

mod check;
mod copy;
mod decode;
mod settings;
mod source;

pub use check::*;
pub use copy::*;
pub(crate) use decode::*;
pub(crate) use settings::*;
pub use source::*;
#[cfg(test)]
mod tests {
    use super::*;
    use mage_stream_ports::BatchMeta;

    fn value(type_oid: u32, text: &str) -> String {
        let mut out = Vec::new();
        write_value(&mut out, type_oid, text.as_bytes());
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn values_keep_their_types_and_digits() {
        assert_eq!(value(16, "t"), "true");
        assert_eq!(value(20, "9223372036854775807"), "9223372036854775807");
        assert_eq!(
            value(1700, "12345678901234567890.123456789"),
            "12345678901234567890.123456789"
        );
        assert_eq!(value(1700, "NaN"), "\"NaN\"");
        assert_eq!(value(701, "-Infinity"), "\"-Infinity\"");
        assert_eq!(value(701, "1e+20"), "1e+20");
        assert_eq!(value(3802, "{\"k\": [1, null]}"), "{\"k\": [1, null]}");
        assert_eq!(value(17, "\\x00ff"), "\"AP8=\"");
        assert_eq!(value(25, "it's \"one\"\n"), "\"it's \\\"one\\\"\\n\"");
        assert_eq!(
            value(1184, "2024-01-01 12:00:00.123456+00"),
            "\"2024-01-01T12:00:00.123456+00:00\""
        );
        assert_eq!(
            value(1114, "2024-01-01 12:00:00"),
            "\"2024-01-01T12:00:00\""
        );
        assert_eq!(value(1184, "infinity"), "\"infinity\"");
        assert_eq!(value(2950, "0000-0009"), "\"0000-0009\"");
    }

    /// Values PostgreSQL could send, and some it could not, of every kind the decoder
    /// handles: each becomes valid JSON and none panics (Linux campaign, stage 3). Not json
    /// and jsonb, nor arrays of them (114, 3802, 199, 3807), which go into the message as
    /// they are: PostgreSQL checks them when it stores them.
    #[test]
    fn any_value_text_becomes_valid_json() {
        const TYPES: [u32; 23] = [
            16, 17, 20, 21, 23, 25, 700, 701, 1000, 1005, 1007, 1009, 1015, 1016, 1021, 1022, 1082,
            1083, 1114, 1184, 1186, 1700, 2950,
        ];
        const PIECES: [&[u8]; 28] = [
            b"{",
            b"}",
            b"\"",
            b"\\",
            b",",
            b"NULL",
            b"null",
            b"1",
            b"-",
            b"+",
            b"e",
            b"E",
            b".",
            b"0",
            b"9",
            b"NaN",
            b"Infinity",
            b"t",
            b"f",
            b" ",
            b":",
            b"[",
            b"]",
            b"=",
            b"\\x",
            b"ab",
            b"\xff\xfe",
            b"\n",
        ];
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut pick = |len: usize| -> usize {
            let len = u64::try_from(len).expect("a short list");
            usize::try_from(next() % len).expect("less than the list's length")
        };
        for _ in 0..200_000 {
            let type_oid = TYPES[pick(TYPES.len())];
            let mut text = Vec::new();
            for _ in 0..pick(12) {
                text.extend_from_slice(PIECES[pick(PIECES.len())]);
            }
            let mut out = Vec::new();
            write_value(&mut out, type_oid, &text);
            assert!(
                serde_json::from_slice::<serde_json::Value>(&out).is_ok(),
                "type {type_oid}, text {:?}: not JSON: {:?}",
                String::from_utf8_lossy(&text),
                String::from_utf8_lossy(&out),
            );
        }
    }

    #[test]
    fn arrays_become_json_arrays() {
        assert_eq!(
            value(1009, "{a,\"b c\",NULL,\"NULL\"}"),
            "[\"a\",\"b c\",null,\"NULL\"]"
        );
        assert_eq!(value(1007, "{{1,2},{3,NULL}}"), "[[1,2],[3,null]]");
        assert_eq!(value(1007, "[0:1]={1,2}"), "[1,2]");
        assert_eq!(value(1007, "{}"), "[]");
        assert_eq!(
            value(1009, "{\"a\\\"b\",\"c\\\\d\"}"),
            "[\"a\\\"b\",\"c\\\\d\"]"
        );
        assert_eq!(value(3807, "{\"{\\\"a\\\": 1}\"}"), "[{\"a\": 1}]");
        assert_eq!(value(1000, "{t,f}"), "[true,false]");
        // Not an array PostgreSQL writes: kept as text.
        assert_eq!(value(1007, "{1,2"), "\"{1,2\"");
    }

    #[test]
    fn commit_times_are_iso_in_utc() {
        assert_eq!(commit_time(0), "2000-01-01T00:00:00.000000+00:00");
        assert_eq!(commit_time(1_500_000), "2000-01-01T00:00:01.500000+00:00");
    }

    #[test]
    fn settings_follow_the_python_source() {
        let settings = Settings::new(&serde_json::json!({
            "host": "db", "database": "app", "user": "me",
            "tables": "orders, sales.items", "start_lsn": "0/16B3748",
        }))
        .unwrap();
        assert_eq!(settings.tables, ["public.orders", "sales.items"]);
        assert_eq!(
            (settings.slot.as_str(), settings.publication.as_str()),
            ("mage_slot", "mage_pub")
        );
        assert_eq!(settings.start_lsn, 0x016B_3748);
        assert!(settings.create_slot);
        assert!(Settings::new(&serde_json::json!({"host": "db", "database": "app"})).is_err());
        assert!(
            Settings::new(&serde_json::json!({
                "host": "db", "database": "app", "user": "me", "start_lsn": "nope",
            }))
            .is_err()
        );
    }

    #[test]
    fn tuples_read_nulls_unchanged_values_and_text() {
        let mut payload = vec![0, 3, b'n', b'u', b't', 0, 0, 0, 2];
        payload.extend_from_slice(b"hi");
        let cells = Reader::new(&payload).tuple().unwrap();
        assert!(matches!(cells[0], Cell::Null));
        assert!(matches!(cells[1], Cell::Unchanged));
        assert!(matches!(&cells[2], Cell::Text(t) if t.as_ref() == b"hi"));
        assert!(Reader::new(&[0, 1, b't', 0, 0, 0, 9]).tuple().is_err());
    }

    /// Every sink took the batch.
    async fn acknowledge(source: &mut PgCdcSource, meta: &BatchMeta) {
        let commits = [Commit {
            partition: PARTITION,
            epoch: meta.id.epoch,
            position: meta.last.clone(),
        }];
        assert_eq!(source.commit(&commits).await, CommitOutcome::Committed);
    }

    /// Drops a test's slot once its walsender has let it go: a closed source's walsender ends
    /// a moment after, and dropping an active slot fails.
    async fn drop_slot(admin: &tokio_postgres::Client, slot: &str) {
        let until = Instant::now() + Duration::from_secs(15);
        loop {
            let active: Option<bool> = admin
                .query_opt(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await
                .unwrap()
                .map(|row| row.get(0));
            if active != Some(true) || Instant::now() > until {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        admin
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .await
            .unwrap();
    }

    #[derive(Default)]
    struct Copied(std::sync::Mutex<Option<Vec<String>>>);

    impl CopyRecord for Copied {
        fn done(&self, _slot: &str) -> Result<Option<Vec<String>>, ConnectorError> {
            Ok(self.0.lock().unwrap().clone())
        }

        fn mark_done(&self, _slot: &str, tables: &[String]) -> Result<(), ConnectorError> {
            *self.0.lock().unwrap() = Some(tables.to_vec());
            Ok(())
        }

        fn forget(&self, _slot: &str) -> Result<(), ConnectorError> {
            *self.0.lock().unwrap() = None;
            Ok(())
        }
    }

    /// Messages as (operation, table, id, v), acknowledged, until `until` holds of them or 30
    /// seconds went by.
    async fn read_until(
        source: &mut PgCdcSource,
        until: impl Fn(&[(String, String, i64, String)]) -> bool,
    ) -> Vec<(String, String, i64, String)> {
        let mut found = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !until(&found) && Instant::now() < deadline {
            if let SourceEvent::Batch { batch, meta } = source.next_event().await.unwrap() {
                for envelope in mage_stream_ports::read_envelope(&batch).unwrap() {
                    let m: Value = serde_json::from_slice(&envelope.value).unwrap();
                    found.push((
                        m["_mage_operation"].as_str().unwrap().to_string(),
                        m["_mage_table"].as_str().unwrap().to_string(),
                        m["id"].as_i64().unwrap(),
                        m["v"].as_str().unwrap_or_default().to_string(),
                    ));
                }
                acknowledge(source, &meta).await;
            }
        }
        found
    }

    /// The engine drops a read when its ticker or a message comes first. Reads dropped at
    /// every point lose nothing (I-360): while the slot waits for a transaction that was
    /// running, and while an update waits for the values PostgreSQL left out of it.
    #[tokio::test]
    async fn reads_dropped_part_way_lose_no_change() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (table, other) = (
            format!("cdc_dropped_{id}"),
            format!("cdc_dropped_other_{id}"),
        );
        let slot = format!("cdc_dropped_{id}");
        config["tables"] = serde_json::json!([format!("public.{table}")]);
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        let settings = Settings::new(&config).unwrap();
        let admin = plain_client(&settings, "test").await.unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        // A value that does not compress, so PostgreSQL keeps it out of the row and leaves
        // it out of an update of another column.
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}, {other}; \
                 CREATE TABLE {table} (id integer PRIMARY KEY, v text, big text); \
                 CREATE TABLE {other} (id integer); \
                 INSERT INTO {table} SELECT 1, 'v0', string_agg(md5(i::text), '') \
                 FROM generate_series(1, 400) i"
            ))
            .await
            .unwrap();
        let big: String = admin
            .query_one(&format!("SELECT big FROM {table}"), &[])
            .await
            .unwrap()
            .get(0);
        // A transaction running while the slot is made: PostgreSQL finishes the slot once it
        // ends, a second from now.
        let holder = plain_client(&settings, "test").await.unwrap();
        holder
            .batch_execute(&format!("BEGIN; INSERT INTO {other} VALUES (1)"))
            .await
            .unwrap();
        let ending = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            holder.batch_execute("COMMIT").await.unwrap();
        });
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(50),
        };
        let mut source = PgCdcSource::new(&config, limits).unwrap();
        // Reads dropped after 1 ms to 1 s: some in the middle of every await, and some long
        // enough for a whole connect.
        let mut patience = [1, 2, 3, 5, 8, 13, 50, 200, 1000].into_iter().cycle();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut next = async |source: &mut PgCdcSource| loop {
            assert!(
                Instant::now() < deadline,
                "the source did not answer in time"
            );
            let wait = Duration::from_millis(patience.next().unwrap());
            match tokio::time::timeout(wait, source.next_event()).await {
                Ok(Ok(event)) => break event,
                Ok(Err(error)) => panic!("the source failed: {error}"),
                Err(_) => {}
            }
        };
        while !matches!(next(&mut source).await, SourceEvent::Assigned { .. }) {}
        ending.await.unwrap();

        let updates = 100;
        for n in 1..=updates {
            admin
                .execute(
                    &format!("UPDATE {table} SET v = $1 WHERE id = 1"),
                    &[&format!("v{n}")],
                )
                .await
                .unwrap();
        }
        let mut read = Vec::new();
        while read.len() < updates && Instant::now() < deadline {
            if let SourceEvent::Batch { batch, meta } = next(&mut source).await {
                for envelope in mage_stream_ports::read_envelope(&batch).unwrap() {
                    let m: Value = serde_json::from_slice(&envelope.value).unwrap();
                    assert_eq!(m["big"].as_str(), Some(big.as_str()), "{}", m["v"]);
                    read.push(m["v"].as_str().unwrap().to_string());
                }
                acknowledge(&mut source, &meta).await;
            }
        }
        let expected: Vec<String> = (1..=updates).map(|n| format!("v{n}")).collect();
        assert_eq!(read, expected);
        source.close().await;
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {table}, {other}"
            ))
            .await
            .unwrap();
    }

    /// I-596: a table added to `tables` after the publication was made got no changes. It is
    /// added to the publication, copied, then followed; the tables copied before are not.
    #[tokio::test]
    async fn a_table_named_later_is_published_copied_then_followed() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (first, added) = (format!("cdc_first_{id}"), format!("cdc_added_{id}"));
        let slot = format!("cdc_added_{id}");
        config["tables"] = serde_json::json!([format!("public.{first}")]);
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {first}, {added}; \
                 CREATE TABLE {first} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {added} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {first} VALUES (1, 'tea'), (2, 'cake'); \
                 INSERT INTO {added} VALUES (10, 'old'), (11, 'kept')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = |config: &Value| {
            PgCdcSource::new(config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start(&config);
        source.next_event().await.unwrap();
        let copied = read_until(&mut source, |f| f.len() >= 2).await;
        assert_eq!(copied.len(), 2, "{copied:?}");
        admin
            .batch_execute(&format!("INSERT INTO {first} VALUES (3, 'pie')"))
            .await
            .unwrap();
        let changed = read_until(&mut source, |f| !f.is_empty()).await;
        assert_eq!(changed, [row("insert", &first, 3, "pie")]);
        source.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );

        // While it is stopped, both tables change; then the added table is named.
        admin
            .batch_execute(&format!(
                "UPDATE {added} SET v = 'changed' WHERE id = 10; \
                 INSERT INTO {added} VALUES (12, 'new'); \
                 UPDATE {first} SET v = 'green tea' WHERE id = 1"
            ))
            .await
            .unwrap();
        config["tables"] =
            serde_json::json!([format!("public.{first}"), format!("public.{added}")]);
        let mut restarted = start(&config);
        restarted.next_event().await.unwrap();
        let copying: Vec<String> = restarted
            .copy_progress()
            .iter()
            .map(|t| t.table.clone())
            .collect();
        assert_eq!(copying, [format!("public.{added}")]);
        let found = read_until(&mut restarted, |f| {
            f.contains(&row("update", &first, 1, "green tea"))
        })
        .await;
        // The added table as it is now (in the heap's order), then the changes since the
        // slot's position.
        let mut copied = found[..3].to_vec();
        copied.sort_by_key(|r| r.2);
        assert_eq!(
            copied,
            [
                row("snapshot", &added, 10, "changed"),
                row("snapshot", &added, 11, "kept"),
                row("snapshot", &added, 12, "new"),
            ],
            "{found:?}"
        );
        assert!(
            found.contains(&row("update", &first, 1, "green tea")),
            "{found:?}"
        );
        // Its changes come now.
        admin
            .batch_execute(&format!("UPDATE {added} SET v = 'later' WHERE id = 11"))
            .await
            .unwrap();
        let later = read_until(&mut restarted, |f| !f.is_empty()).await;
        assert_eq!(later, [row("update", &added, 11, "later")]);
        restarted.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{added}"), format!("public.{first}")])
        );

        // The next start copies nothing.
        let mut again = start(&config);
        again.next_event().await.unwrap();
        assert!(again.copy.is_none());
        again.close().await;

        // A publication the stream does not make is not changed: the stream says what to run.
        let other = format!("cdc_other_{id}");
        admin
            .batch_execute(&format!("CREATE TABLE {other} (id integer PRIMARY KEY)"))
            .await
            .unwrap();
        config["tables"] =
            serde_json::json!([format!("public.{first}"), format!("public.{other}")]);
        config["create_slot"] = false.into();
        let mut refused = start(&config);
        let error = refused.next_event().await.unwrap_err();
        assert!(
            error.message.contains(&format!(
                r#"run ALTER PUBLICATION "{slot}" ADD TABLE "public"."{other}""#
            )),
            "{}",
            error.message
        );
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {first}, {added}, {other}"
            ))
            .await
            .unwrap();
    }

    /// I-611: a table taken out of `tables` gets no changes, yet still counted as copied, so
    /// naming it again never copied it and the changes made while it was out were lost.
    #[tokio::test]
    async fn a_table_taken_out_and_named_again_is_copied_again() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (kept, out) = (format!("cdc_kept_{id}"), format!("cdc_out_{id}"));
        let slot = format!("cdc_out_{id}");
        let both = serde_json::json!([format!("public.{kept}"), format!("public.{out}")]);
        config["tables"] = both.clone();
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {kept}, {out}; \
                 CREATE TABLE {kept} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {out} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {kept} VALUES (1, 'a'); INSERT INTO {out} VALUES (10, 'b')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = |config: &Value| {
            PgCdcSource::new(config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start(&config);
        source.next_event().await.unwrap();
        assert_eq!(read_until(&mut source, |f| f.len() >= 2).await.len(), 2);
        admin
            .batch_execute(&format!("INSERT INTO {kept} VALUES (2, 'c')"))
            .await
            .unwrap();
        read_until(&mut source, |f| !f.is_empty()).await;
        source.close().await;

        // Taken out: the record keeps the other table, and its changes are not read.
        config["tables"] = serde_json::json!([format!("public.{kept}")]);
        let mut without = start(&config);
        without.next_event().await.unwrap();
        assert!(without.copy.is_none());
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{kept}")])
        );
        admin
            .batch_execute(&format!(
                "UPDATE {out} SET v = 'while out' WHERE id = 10; INSERT INTO {kept} VALUES (3, 'd')"
            ))
            .await
            .unwrap();
        let found = read_until(&mut without, |f| !f.is_empty()).await;
        assert_eq!(found, [row("insert", &kept, 3, "d")]);
        without.close().await;

        // Named again: copied again, as it is now.
        config["tables"] = both;
        let mut again = start(&config);
        again.next_event().await.unwrap();
        let copying: Vec<String> = again
            .copy_progress()
            .iter()
            .map(|t| t.table.clone())
            .collect();
        assert_eq!(copying, [format!("public.{out}")]);
        let copied = read_until(&mut again, |f| !f.is_empty()).await;
        assert_eq!(copied, [row("snapshot", &out, 10, "while out")]);
        again.close().await;

        // Every table recorded taken out: the record goes, and the next start copies what
        // is named.
        config["tables"] = serde_json::json!([format!("public.{out}")]);
        let only_out = start(&config);
        *record.0.lock().unwrap() = Some(vec![format!("public.{kept}")]);
        only_out
            .forget_unread(&[format!("public.{out}")], false)
            .unwrap();
        assert_eq!(record.0.lock().unwrap().clone(), None);
        drop(only_out);
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {kept}, {out}"
            ))
            .await
            .unwrap();
    }

    /// A publication the user keeps, listing its tables: a table added to it is copied at
    /// the next start (its rows before were never in the log the stream reads), one taken out
    /// and added again is copied again. FOR ALL TABLES copies nothing new: a table made later
    /// comes through the log from its start.
    #[tokio::test]
    async fn a_listing_publication_copies_the_tables_added_to_it() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (first, later) = (format!("cdc_pub_first_{id}"), format!("cdc_pub_later_{id}"));
        let slot = format!("cdc_pub_{id}");
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        config["snapshot"] = "initial".into();
        config["create_slot"] = false.into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {first}, {later}; \
                 CREATE TABLE {first} (id integer PRIMARY KEY, v text); \
                 CREATE TABLE {later} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {first} VALUES (1, 'a'); INSERT INTO {later} VALUES (20, 'old'); \
                 CREATE PUBLICATION {slot} FOR TABLE {first}"
            ))
            .await
            .unwrap();
        admin
            .query(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&slot],
            )
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let record = Arc::new(Copied::default());
        let start = || {
            PgCdcSource::new(&config, limits)
                .unwrap()
                .with_copy_record(record.clone())
        };
        let row = |op: &str, table: &str, id: i64, v: &str| {
            (op.to_string(), table.to_string(), id, v.to_string())
        };
        let mut source = start();
        source.next_event().await.unwrap();
        assert_eq!(
            read_until(&mut source, |f| !f.is_empty()).await,
            [row("snapshot", &first, 1, "a")]
        );
        source.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );

        // Added to the publication with a row it had before: copied at the next start.
        admin
            .batch_execute(&format!("ALTER PUBLICATION {slot} ADD TABLE {later}"))
            .await
            .unwrap();
        let mut added = start();
        added.next_event().await.unwrap();
        let copying: Vec<String> = added
            .copy_progress()
            .iter()
            .map(|t| t.table.clone())
            .collect();
        assert_eq!(copying, [format!("public.{later}")]);
        assert_eq!(
            read_until(&mut added, |f| !f.is_empty()).await,
            [row("snapshot", &later, 20, "old")]
        );
        added.close().await;

        // Out of the publication, changed, added again: copied again as it is.
        admin
            .batch_execute(&format!("ALTER PUBLICATION {slot} DROP TABLE {later}"))
            .await
            .unwrap();
        let mut without = start();
        without.next_event().await.unwrap();
        assert!(without.copy.is_none());
        without.close().await;
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );
        admin
            .batch_execute(&format!(
                "UPDATE {later} SET v = 'while out' WHERE id = 20; \
                 ALTER PUBLICATION {slot} ADD TABLE {later}"
            ))
            .await
            .unwrap();
        let mut again = start();
        again.next_event().await.unwrap();
        assert_eq!(
            read_until(&mut again, |f| !f.is_empty()).await,
            [row("snapshot", &later, 20, "while out")]
        );
        again.close().await;

        // FOR ALL TABLES: nothing new is copied, and nothing is forgotten.
        let all = start();
        let tables = [format!("public.{first}"), format!("public.{later}")];
        assert!(all.to_copy(&tables, true).unwrap().is_empty());
        *record.0.lock().unwrap() = Some(vec![format!("public.{first}")]);
        all.forget_unread(&tables[1..], true).unwrap();
        assert_eq!(
            record.0.lock().unwrap().clone(),
            Some(vec![format!("public.{first}")])
        );
        drop(all);
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION {slot}; DROP TABLE {first}, {later}"
            ))
            .await
            .unwrap();
    }

    /// A named table renamed while the stream runs stays in the publication; its changes come
    /// under the new name, which the stream does not read: it says so, once.
    #[tokio::test]
    async fn a_renamed_table_is_named_in_a_warning() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let (table, moved) = (format!("cdc_renamed_{id}"), format!("cdc_moved_{id}"));
        let slot = format!("cdc_renamed_{id}");
        config["tables"] = serde_json::json!([format!("public.{table}")]);
        config["replication_slot"] = slot.clone().into();
        config["publication_name"] = slot.clone().into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}, {moved}; \
                 CREATE TABLE {table} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {table} VALUES (1, 'a')"
            ))
            .await
            .unwrap();
        let limits = BatchLimits {
            max_records: 100,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let mut source = PgCdcSource::new(&config, limits).unwrap();
        source.next_event().await.unwrap();
        admin
            .batch_execute(&format!(
                "ALTER TABLE {table} RENAME TO {moved}; UPDATE {moved} SET v = 'b' WHERE id = 1"
            ))
            .await
            .unwrap();
        let until = Instant::now() + Duration::from_secs(15);
        while source.renamed.is_empty() && Instant::now() < until {
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                acknowledge(&mut source, &meta).await;
            }
        }
        assert_eq!(
            source.renamed.values().cloned().collect::<Vec<_>>(),
            [format!("public.{moved}")]
        );
        source.close().await;
        // Started again with the old name: the stream stops and says so.
        let error = PgCdcSource::new(&config, limits)
            .unwrap()
            .next_event()
            .await
            .unwrap_err();
        assert!(
            error.message.contains("(renamed or dropped?)"),
            "{}",
            error.message
        );
        drop_slot(&admin, &slot).await;
        admin
            .batch_execute(&format!("DROP PUBLICATION {slot}; DROP TABLE {moved}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_initial_copy_lags_by_the_rows_left_then_the_source_is_caught_up() {
        let Some(mut config) = crate::history::tests::server() else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let id = std::process::id();
        let table = format!("cdc_copy_lag_{id}");
        let second = format!("cdc_copy_lag_second_{id}");
        config["tables"] =
            serde_json::json!([format!("public.{table}"), format!("public.{second}")]);
        config["replication_slot"] = format!("cdc_copy_lag_{id}").into();
        config["publication_name"] = format!("cdc_copy_lag_{id}").into();
        config["snapshot"] = "initial".into();
        let admin = plain_client(&Settings::new(&config).unwrap(), "test")
            .await
            .unwrap();
        let wal_level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        if wal_level != "logical" {
            eprintln!("the test server's wal_level is {wal_level}, not logical: skipped");
            return;
        }
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; \
                 CREATE TABLE {table} (id integer PRIMARY KEY, v text); \
                 INSERT INTO {table} SELECT n, 'row ' || n FROM generate_series(1, 1200) n; \
                 DROP TABLE IF EXISTS {second}; \
                 CREATE TABLE {second} (id integer PRIMARY KEY); \
                 INSERT INTO {second} SELECT n FROM generate_series(1, 300) n; \
                 ANALYZE {table}; ANALYZE {second}"
            ))
            .await
            .unwrap();
        // Batches end at the first table's last row: it is done while the second's rows wait
        // for the sinks.
        let limits = BatchLimits {
            max_records: 400,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(200),
        };
        let mut source = PgCdcSource::new(&config, limits).unwrap();

        source.next_event().await.unwrap();
        assert_eq!(source.lag(), BTreeMap::from([(0, 1500)]));
        let progress = source.copy_progress();
        assert_eq!(
            progress
                .iter()
                .map(|t| (t.table.as_str(), t.estimate))
                .collect::<Vec<_>>(),
            [
                (format!("public.{table}").as_str(), Some(1200)),
                (format!("public.{second}").as_str(), Some(300)),
            ]
        );
        let mut copied = 0;
        let mut lags = Vec::new();
        let mut done = Vec::new();
        for _ in 0..100 {
            if source.copy.is_none() {
                break;
            }
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                copied += meta.records;
                lags.push(source.lag().get(&0).copied().unwrap_or(0));
                for acknowledged in [false, true] {
                    if acknowledged {
                        acknowledge(&mut source, &meta).await;
                    }
                    let progress = source.copy_progress();
                    done.push((progress[0].done, progress[1].done));
                }
            }
        }
        assert_eq!(copied, 1500);
        // It falls as rows are copied, and the changes that follow have no estimate.
        assert!(lags.windows(2).all(|w| w[0] >= w[1]), "{lags:?}");
        assert!(lags[0] < 1500, "{lags:?}");
        assert!(source.lag().is_empty());
        // A table is done once its rows are all read and acknowledged, in order.
        assert!(done.contains(&(true, false)), "{done:?}");
        assert!(!done.contains(&(false, true)), "{done:?}");
        let progress = source.copy_progress();
        assert_eq!(
            progress
                .iter()
                .map(|t| (t.copied, t.done))
                .collect::<Vec<_>>(),
            [(1200, true), (300, true)]
        );

        // Nothing more to read and everything acknowledged: caught up through about now.
        let until = Instant::now() + Duration::from_secs(15);
        while source.caught_up().is_none() && Instant::now() < until {
            if let SourceEvent::Batch { meta, .. } = source.next_event().await.unwrap() {
                acknowledge(&mut source, &meta).await;
            }
        }
        let now = chrono::Utc::now().timestamp_micros();
        let through = source.caught_up().expect("caught up within 15 s");
        assert!(
            through <= now && through > now - 20_000_000,
            "{through} {now}"
        );

        source.close().await;
        drop_slot(&admin, &format!("cdc_copy_lag_{id}")).await;
        admin
            .batch_execute(&format!(
                "DROP PUBLICATION cdc_copy_lag_{id}; DROP TABLE {table}, {second}"
            ))
            .await
            .unwrap();
    }
}
