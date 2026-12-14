//! What control's boundary job writes to the ledger, as functions over a connection of the role
//! `sn46_feed` (ADR 0026); the job itself, and its clock, are control's.
//!
//! At each epoch boundary the job records the epoch's watermark and its work set in one
//! transaction, under the ledger's epoch lock: no settlement is in flight, so the watermark is
//! the journal's top and the work set is every miner settlement since the watermark before it.
//! Epochs are recorded in order, each once, so the work sets tile the journal: no settlement is
//! skipped, none is claimed twice.

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Bool, Nullable, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_hop::crypto::sha256;
use sn46_ledger::schema::ledger::settlements;
use sn46_ledger::schema::validator::{epoch_watermarks, epoch_work};
use sn46_ledger::settle::EPOCH_LOCK;

use crate::EpochError;
use crate::feed::encode_work;
use crate::source::Watermark;
use crate::store::{settled_work, signed, units, watermark};

/// How long the wait for the epoch lock may last (Postgres `lock_timeout`), as the ledger's own.
const LOCK_WAIT: &str = "10s";

// The queued advisory lock returns `void`, which diesel cannot type: called as `... IS NULL`, a
// boolean Postgres evaluates only once the lock is granted (as the ledger calls it).
diesel::define_sql_function! {
    fn pg_advisory_xact_lock(key: BigInt) -> Nullable<Text>;
}
diesel::define_sql_function! {
    fn set_config(name: Text, value: Text, local: Bool) -> Text;
}

/// Builds and stores the work set of epoch `key`, which ends at its watermark `to_seq` and starts
/// at the watermark before it.
async fn store_work(
    conn: &mut AsyncPgConnection,
    key: i64,
    to_seq: u64,
    now_ms: u64,
) -> Result<(), EpochError> {
    let before: Option<i64> = epoch_watermarks::table
        .filter(epoch_watermarks::epoch.lt(key))
        .order(epoch_watermarks::epoch.desc())
        .select(epoch_watermarks::to_seq)
        .first(conn)
        .await
        .optional()?;
    let from_seq = before.map(units).transpose()?.unwrap_or(0);
    if from_seq > to_seq {
        return Err(EpochError::WatermarkOrder);
    }
    let work = settled_work(conn, from_seq, to_seq).await?;
    let blob = encode_work(&work).map_err(|_| EpochError::Range("work rows"))?;
    diesel::insert_into(epoch_work::table)
        .values((
            epoch_work::epoch.eq(key),
            epoch_work::from_seq.eq(signed(from_seq, "watermark")?),
            epoch_work::to_seq.eq(signed(to_seq, "watermark")?),
            epoch_work::rows_count.eq(i64::try_from(work.len()).unwrap_or(i64::MAX)),
            epoch_work::sha256.eq(sha256(&blob).to_vec()),
            epoch_work::blob.eq(blob),
            epoch_work::built_ms.eq(signed(now_ms, "time")?),
        ))
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    Ok(())
}

async fn record(
    conn: &mut AsyncPgConnection,
    key: i64,
    now_ms: u64,
) -> Result<Watermark, EpochError> {
    let _: String =
        diesel::select(set_config("lock_timeout", LOCK_WAIT, true)).get_result(conn).await?;
    let _: bool =
        diesel::select(pg_advisory_xact_lock(EPOCH_LOCK).is_null()).get_result(conn).await?;
    if let Some(recorded) = watermark(conn, key).await? {
        return Ok(recorded);
    }
    let later: i64 = epoch_watermarks::table
        .filter(epoch_watermarks::epoch.gt(key))
        .count()
        .get_result(conn)
        .await?;
    if later > 0 {
        return Err(EpochError::WatermarkOrder);
    }
    // Under the lock no settlement is in flight: everything up to the top is committed.
    let top: Option<i64> =
        settlements::table.select(diesel::dsl::max(settlements::ledger_seq)).first(conn).await?;
    let to_seq = units(top.unwrap_or(0))?;
    diesel::insert_into(epoch_watermarks::table)
        .values((
            epoch_watermarks::epoch.eq(key),
            epoch_watermarks::to_seq.eq(signed(to_seq, "watermark")?),
            epoch_watermarks::recorded_ms.eq(signed(now_ms, "time")?),
        ))
        .execute(conn)
        .await?;
    store_work(conn, key, to_seq, now_ms).await?;
    Ok(Watermark { to_seq, work_recorded: true })
}

/// Records the watermark of the epoch `key` at the journal's top, with its work set, once: a
/// second call (a retry, a second control) answers with what is recorded. An epoch below one
/// already recorded is refused ([`EpochError::WatermarkOrder`]): its work is in that one's set.
pub async fn record_boundary(
    conn: &mut AsyncPgConnection,
    key: i64,
    now_ms: u64,
) -> Result<Watermark, EpochError> {
    debug_assert!(key >= 0, "an epoch key is a block number");
    conn.transaction(async |conn| record(conn, key, now_ms).await).await
}
