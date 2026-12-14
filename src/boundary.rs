//! What control's boundary job writes to the ledger, as functions over a connection of the role
//! `sn46_feed` (ADR 0026); the job itself, and its clock, are control's.
//!
//! At each epoch boundary the job records the epoch's watermark and its work set in one
//! transaction, under the ledger's epoch lock: no settlement is in flight, so the watermark is
//! the journal's top and the work set is every miner settlement since the watermark before it.
//! Epochs are recorded in order, each once. When the job was away over one or more boundaries
//! it records, on its return, every boundary it missed, oldest first, at the sequence of that
//! moment: the first carries the backlog, the others are empty. So the work sets tile the
//! journal: no settlement is skipped, none is claimed twice.

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Bool, Nullable, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_hop::crypto::sha256;
use sn46_ledger::schema::ledger::settlements;
use sn46_ledger::schema::validator::{epoch_watermarks, epoch_work, summaries};
use sn46_ledger::settle::EPOCH_LOCK;

use crate::EpochError;
use crate::feed::encode_work;
use crate::source::Watermark;
use crate::store::{settled_work, signed, units, watermark};

/// The most boundaries recorded in one call (a return after a longer outage is refused by name,
/// [`EpochError::Backlog`], and is an operator's to look at), and the most work sets one
/// [`backfill_work`] pass builds.
pub const BACKLOG_MAX: usize = 64;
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

/// Under the epoch lock, records every epoch of `keys` (ascending) that has no watermark yet at
/// the journal's top as it is now: one position for all of them, so the first takes the work
/// since the watermark before it and the others take none.
async fn record(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
) -> Result<Vec<Watermark>, EpochError> {
    let _: String =
        diesel::select(set_config("lock_timeout", LOCK_WAIT, true)).get_result(conn).await?;
    let _: bool =
        diesel::select(pg_advisory_xact_lock(EPOCH_LOCK).is_null()).get_result(conn).await?;
    // Under the lock no settlement is in flight: everything up to the top is committed.
    let top: Option<i64> =
        settlements::table.select(diesel::dsl::max(settlements::ledger_seq)).first(conn).await?;
    let to_seq = units(top.unwrap_or(0))?;
    let latest = latest_boundary(conn).await?;
    let mut recorded = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(stands) = watermark(conn, *key).await? {
            recorded.push(stands);
            continue;
        }
        // Below an epoch recorded before this call: its work is in that one's set.
        if latest.is_some_and(|latest| latest > *key) {
            return Err(EpochError::WatermarkOrder);
        }
        diesel::insert_into(epoch_watermarks::table)
            .values((
                epoch_watermarks::epoch.eq(*key),
                epoch_watermarks::to_seq.eq(signed(to_seq, "watermark")?),
                epoch_watermarks::recorded_ms.eq(signed(now_ms, "time")?),
            ))
            .execute(conn)
            .await?;
        store_work(conn, *key, to_seq, now_ms).await?;
        recorded.push(Watermark { to_seq, work_recorded: true });
    }
    Ok(recorded)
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
    let recorded = record_boundaries(conn, &[key], now_ms).await?;
    recorded.first().copied().ok_or(EpochError::Corrupt("watermark vanished"))
}

/// The key of the latest epoch a watermark is recorded for: the boundaries after it, up to the
/// one that just passed, are the ones to record. `None` on a ledger that has none (a cold
/// start: only the boundary that just passed is recorded, and it takes all the work so far).
pub async fn latest_boundary(conn: &mut AsyncPgConnection) -> Result<Option<i64>, EpochError> {
    let latest: Option<i64> = epoch_watermarks::table
        .select(diesel::dsl::max(epoch_watermarks::epoch))
        .first(conn)
        .await?;
    Ok(latest)
}

/// Records every boundary in `keys`, the missed ones and the one that just passed, oldest
/// first, in one transaction at one position of the journal: the first takes the backlog and
/// the rest are empty, whatever settles meanwhile. One already recorded answers with what
/// stands. `keys` ascend; more than [`BACKLOG_MAX`] are refused before anything is written.
pub async fn record_boundaries(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
) -> Result<Vec<Watermark>, EpochError> {
    if keys.len() > BACKLOG_MAX {
        return Err(EpochError::Backlog { missed: keys.len() });
    }
    if !keys.is_sorted_by(|a, b| a < b) {
        return Err(EpochError::WatermarkOrder);
    }
    conn.transaction(async |conn| record(conn, keys, now_ms).await).await
}

/// Builds work sets for the watermarks that have none and lie above every stored summary:
/// watermarks recorded before work sets were, which no close has covered yet, so the first
/// closes through the endpoint find their work. Those at or below a summary stay as they are,
/// for ever: their closes were signed without a work hash and read the journal. The cutoff is
/// any validator's latest summary, not the reference's, so naming another reference never makes
/// a closed epoch's work set appear.
///
/// One call builds the oldest [`BACKLOG_MAX`] and answers `(built, waiting)`: how many it built
/// and how many still wait. The job calls again, pass after pass, until none waits. Recording a
/// boundary does not wait for that: a new work set starts at the watermark before it whether or
/// not that one's set is built yet. Only a close whose range reaches into watermarks still
/// waiting is refused (its work sets do not tile yet) until the passes are through.
pub async fn backfill_work(
    conn: &mut AsyncPgConnection,
    now_ms: u64,
) -> Result<(usize, usize), EpochError> {
    conn.transaction(async |conn| {
        let closed: Option<i64> =
            summaries::table.select(diesel::dsl::max(summaries::epoch)).first(conn).await?;
        let bare = epoch_watermarks::table
            .filter(epoch_watermarks::epoch.gt(closed.unwrap_or(-1)))
            .filter(epoch_watermarks::epoch.ne_all(epoch_work::table.select(epoch_work::epoch)));
        let all: i64 = bare.count().get_result(conn).await?;
        let oldest: Vec<(i64, i64)> = bare
            .order(epoch_watermarks::epoch.asc())
            .select((epoch_watermarks::epoch, epoch_watermarks::to_seq))
            .limit(i64::try_from(BACKLOG_MAX).unwrap_or(i64::MAX))
            .load(conn)
            .await?;
        for (key, to_seq) in &oldest {
            store_work(conn, *key, units(*to_seq)?, now_ms).await?;
        }
        let waiting = usize::try_from(all).unwrap_or(usize::MAX).saturating_sub(oldest.len());
        Ok((oldest.len(), waiting))
    })
    .await
}
