//! The ledger over Postgres, as control's ledger endpoint reads and writes it for a validator
//! (ADR 0026): [`PgSource`] is [`EpochSource`] on the per-validator `validator` schema, with the
//! role `sn46_feed`. Summaries, verdicts, payout lines and commits are read and written under the
//! validator's hotkey only; watermarks and work sets are control's ([`crate::boundary`]) and only
//! read here.
//!
//! Work is read from the work sets control recorded: the blobs that tile the range, each checked
//! against its stored SHA-256. An epoch from before work sets were recorded has none, and its
//! work is read from the settlement journal as it was then.

use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use sn46_ledger::schema::ledger::{rate_cards, settlements};
use sn46_ledger::schema::validator::{
    audit_verdicts, commits, epoch_payouts, epoch_watermarks, epoch_work, reference, summaries,
};
use sn46_types::ids::{Hotkey, RateVersion, Uid};
use sn46_types::record::{Body, SpoolRecord};
use sn46_types::units::{Owed, RateCard, Units};

use crate::EpochError;
use crate::feed::wire::{StoredCard, WORK_BYTES_MAX, WORK_SETS_MAX};
use crate::feed::{WORK_HEADER_LEN, WORK_ROW_LEN, WORK_ROWS_MAX, WorkSet, tile};
use crate::inputs::Work;
use crate::rates::{Reading, parse_rate_file};
use crate::source::{
    CHECKPOINT_LOOKBACK, Commit, Earlier, EpochSource, PayoutLines, PayoutRow, Predecessor,
    RATE_CARDS_CITED_MAX, StoredSummary, Verdict, Watermark, follows, names_its_work, same_payouts,
    settles, starts_from_checkpoint,
};

/// A connection pool to the ledger's database.
#[derive(Clone)]
pub struct Store {
    pool: Pool<AsyncPgConnection>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store").field("pool_max", &self.pool.status().max_size).finish()
    }
}

/// A `validator.epoch_payouts` row as read: uid, hotkey, claim, credited, carried, dust, idle
/// count, hash.
type PayoutTuple = (i32, Vec<u8>, i64, i64, i64, i64, Option<i64>, Vec<u8>);

/// A `validator.epoch_payouts` row as inserted.
type PayoutValues = (
    diesel::dsl::Eq<epoch_payouts::validator, Vec<u8>>,
    diesel::dsl::Eq<epoch_payouts::epoch, i64>,
    diesel::dsl::Eq<epoch_payouts::uid, i32>,
    diesel::dsl::Eq<epoch_payouts::hotkey, Vec<u8>>,
    diesel::dsl::Eq<epoch_payouts::claim, i64>,
    diesel::dsl::Eq<epoch_payouts::credited, i64>,
    diesel::dsl::Eq<epoch_payouts::carried, i64>,
    diesel::dsl::Eq<epoch_payouts::dust_written_off, i64>,
    diesel::dsl::Eq<epoch_payouts::idle_epochs, Option<i64>>,
    diesel::dsl::Eq<epoch_payouts::summary_hash, Vec<u8>>,
);

/// A `validator.summaries` row as read: epoch, hash, bytes, signature, and the predecessor's
/// validator, epoch and hash.
type SummaryRow = (i64, Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<i64>, Option<Vec<u8>>);

const SUMMARY_COLUMNS: (
    summaries::epoch,
    summaries::hash,
    summaries::bytes,
    summaries::signer_sig,
    summaries::previous_validator,
    summaries::previous_epoch,
    summaries::previous,
) = (
    summaries::epoch,
    summaries::hash,
    summaries::bytes,
    summaries::signer_sig,
    summaries::previous_validator,
    summaries::previous_epoch,
    summaries::previous,
);

/// A `validator.epoch_work` row as read: epoch, from, to, row count, SHA-256, length in bytes.
type WorkSetRow = (i64, i64, i64, i64, Vec<u8>, i32);

diesel::define_sql_function! {
    fn octet_length(bytes: diesel::sql_types::Bytea) -> diesel::sql_types::Integer;
}
diesel::define_sql_function! {
    /// Postgres's `substring(bytea, start, count)`, `start` counted from 1.
    fn substring(bytes: diesel::sql_types::Bytea, start: diesel::sql_types::Integer,
                 count: diesel::sql_types::Integer) -> diesel::sql_types::Bytea;
}

fn work_set(row: WorkSetRow) -> Result<WorkSet, EpochError> {
    let (key, from_seq, to_seq, rows, hash, len) = row;
    Ok(WorkSet {
        key,
        from_seq: units(from_seq)?,
        to_seq: units(to_seq)?,
        rows: units(rows)?,
        sha256: hash32(&hash)?,
        len: units(i64::from(len))?,
    })
}

fn hash32(bytes: &[u8]) -> Result<[u8; 32], EpochError> {
    bytes.try_into().map_err(|_| EpochError::Corrupt("a hash is not 32 bytes"))
}

fn hotkey(bytes: &[u8]) -> Result<Hotkey, EpochError> {
    hash32(bytes).map(Hotkey::from_public_key)
}

pub(crate) fn units(v: i64) -> Result<u64, EpochError> {
    u64::try_from(v).map_err(|_| EpochError::Corrupt("a negative amount"))
}

pub(crate) fn signed(v: u64, what: &'static str) -> Result<i64, EpochError> {
    i64::try_from(v).map_err(|_| EpochError::Range(what))
}

fn stored(row: SummaryRow) -> Result<StoredSummary, EpochError> {
    let (key, hash, bytes, signature, validator, epoch, previous) = row;
    let previous = match (validator, epoch, previous) {
        (Some(validator), Some(key), Some(hash)) => {
            Some(Predecessor { validator: hotkey(&validator)?, key, hash: hash32(&hash)? })
        }
        (None, None, None) => None,
        _ => return Err(EpochError::Corrupt("half a predecessor is stored")),
    };
    Ok(StoredSummary { key, hash: hash32(&hash)?, previous, bytes, signature })
}

/// Every miner settlement in `(from_seq, to_seq]` from the journal, in its order, those that
/// owe nothing included: what a work set is built from, and what an epoch without one reads.
pub(crate) async fn settled_work(
    conn: &mut AsyncPgConnection,
    from_seq: u64,
    to_seq: u64,
) -> Result<Vec<Work>, EpochError> {
    debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
    let rows: Vec<Vec<u8>> = settlements::table
        .filter(settlements::ledger_seq.gt(signed(from_seq, "watermark")?))
        .filter(settlements::ledger_seq.le(signed(to_seq, "watermark")?))
        .filter(settlements::payee_hotkey.is_not_null())
        .order(settlements::ledger_seq.asc())
        .select(settlements::record)
        // One more than a work set holds, so a larger epoch is seen and refused.
        .limit(i64::try_from(WORK_ROWS_MAX).unwrap_or(i64::MAX).saturating_add(1))
        .load(conn)
        .await?;
    if rows.len() > WORK_ROWS_MAX {
        return Err(EpochError::Range("more settlements in one epoch than a close reads"));
    }
    rows.iter().map(|bytes| work_of(bytes)).collect()
}

/// The watermark of epoch `key`, and whether its work set is recorded with it.
pub(crate) async fn watermark(
    conn: &mut AsyncPgConnection,
    key: i64,
) -> Result<Option<Watermark>, EpochError> {
    let found: Option<(i64, Option<i64>)> = epoch_watermarks::table
        .left_join(epoch_work::table.on(epoch_work::epoch.eq(epoch_watermarks::epoch)))
        .filter(epoch_watermarks::epoch.eq(key))
        .select((epoch_watermarks::to_seq, epoch_work::epoch.nullable()))
        .first(conn)
        .await
        .optional()?;
    let Some((to_seq, work)) = found else { return Ok(None) };
    Ok(Some(Watermark { to_seq: units(to_seq)?, work_recorded: work.is_some() }))
}

impl Store {
    /// A pool of at most `max` connections to `url`. Connects lazily.
    pub fn connect(url: &str, max: usize) -> Result<Self, EpochError> {
        debug_assert!((1..=16).contains(&max), "a close needs few connections");
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
        let pool = Pool::builder(manager)
            .max_size(max)
            .build()
            .map_err(|e| EpochError::Ledger(e.to_string()))?;
        Ok(Self { pool })
    }

    async fn conn(&self) -> Result<Object<AsyncPgConnection>, EpochError> {
        self.pool.get().await.map_err(|e| EpochError::Ledger(e.to_string()))
    }

    /// The ledger as `validator` sees it.
    pub fn source(&self, validator: Hotkey) -> PgSource {
        PgSource { store: self.clone(), validator }
    }
}

/// One validator's view of the ledger in Postgres.
#[derive(Debug, Clone)]
pub struct PgSource {
    store: Store,
    validator: Hotkey,
}

impl PgSource {
    fn me(&self) -> Vec<u8> {
        self.validator.public_key().to_vec()
    }

    /// The recorded work sets inside `(from_seq, to_seq]` that hold settlements, ascending by
    /// epoch, without their bytes: what the endpoint lists for a close. None for a range from
    /// before work sets were recorded. The set of an epoch that covers no settlement is not
    /// listed: it lies on an edge of other closes' ranges as much as inside this one, and adds
    /// nothing to any.
    pub async fn work_sets(&self, from_seq: u64, to_seq: u64) -> Result<Vec<WorkSet>, EpochError> {
        let mut c = self.store.conn().await?;
        let sets: Vec<WorkSetRow> = epoch_work::table
            .filter(epoch_work::from_seq.ge(signed(from_seq, "watermark")?))
            .filter(epoch_work::to_seq.le(signed(to_seq, "watermark")?))
            .filter(epoch_work::to_seq.gt(epoch_work::from_seq))
            .order(epoch_work::epoch.asc())
            .select((
                epoch_work::epoch,
                epoch_work::from_seq,
                epoch_work::to_seq,
                epoch_work::rows_count,
                epoch_work::sha256,
                octet_length(epoch_work::blob),
            ))
            // One more than a close reads, so a longer range is seen and refused.
            .limit(i64::try_from(WORK_SETS_MAX).unwrap_or(i64::MAX).saturating_add(1))
            .load(&mut c)
            .await?;
        if sets.len() > WORK_SETS_MAX {
            return Err(EpochError::Range("more work sets in one close than it reads"));
        }
        sets.into_iter().map(work_set).collect()
    }

    /// At most `len` bytes of the work set of epoch `key` from `offset`: what the endpoint
    /// serves a range of. Empty past its end, or when no work set is recorded for the epoch.
    pub async fn work_bytes(&self, key: i64, offset: u64, len: u32) -> Result<Vec<u8>, EpochError> {
        let start = offset.checked_add(1).and_then(|start| i32::try_from(start).ok());
        let start = start.ok_or(EpochError::Range("work set offset"))?;
        let count = i32::try_from(len.min(WORK_BYTES_MAX)).unwrap_or(i32::MAX);
        let mut c = self.store.conn().await?;
        let found: Option<Vec<u8>> = epoch_work::table
            .filter(epoch_work::epoch.eq(key))
            .select(substring(epoch_work::blob, start, count))
            .first(&mut c)
            .await
            .optional()?;
        Ok(found.unwrap_or_default())
    }

    /// The rate files stored under `versions`, verbatim, ascending by version: what the endpoint
    /// answers, and the validator reads. `version = ANY(...)`, never every card (the price check
    /// loads a version an epoch per cost-plus model, so the table only grows).
    pub async fn rate_card_bodies(
        &self,
        versions: &[RateVersion],
    ) -> Result<Vec<StoredCard>, EpochError> {
        if versions.len() > RATE_CARDS_CITED_MAX {
            return Err(EpochError::TooManyCards { cited: versions.len() });
        }
        if versions.is_empty() {
            return Ok(Vec::new());
        }
        // The column is a positive `INTEGER`: a version past it is one the ledger cannot hold.
        let wanted: Vec<i32> =
            versions.iter().filter_map(|version| i32::try_from(version.get()).ok()).collect();
        let mut c = self.store.conn().await?;
        let stored: Vec<(i32, Vec<u8>)> = rate_cards::table
            .filter(rate_cards::version.eq_any(wanted))
            .order(rate_cards::version.asc())
            .select((rate_cards::version, rate_cards::body))
            .load(&mut c)
            .await?;
        debug_assert!(stored.len() <= versions.len(), "one card per version");
        let card = |(version, body): (i32, Vec<u8>)| {
            let version =
                u32::try_from(version).map_err(|_| EpochError::Corrupt("rate version"))?;
            Ok(StoredCard { version: RateVersion::new(version), body })
        };
        stored.into_iter().map(card).collect()
    }

    /// One payout line as inserted. Ten columns: see [`INSERT_LINES_MAX`].
    fn payout_values(
        &self,
        key: i64,
        summary_hash: &[u8; 32],
        r: &PayoutRow,
    ) -> Result<PayoutValues, EpochError> {
        Ok((
            epoch_payouts::validator.eq(self.me()),
            epoch_payouts::epoch.eq(key),
            epoch_payouts::uid.eq(i32::from(r.uid.get())),
            epoch_payouts::hotkey.eq(r.hotkey.public_key().to_vec()),
            epoch_payouts::claim.eq(signed(r.claim.units().get(), "claim")?),
            epoch_payouts::credited.eq(signed(r.credited.get(), "credited")?),
            epoch_payouts::carried.eq(signed(r.carried.units().get(), "carried")?),
            epoch_payouts::dust_written_off.eq(signed(r.dust_written_off.units().get(), "dust")?),
            epoch_payouts::idle_epochs.eq(r.idle_epochs.map(i64::from)),
            epoch_payouts::summary_hash.eq(summary_hash.to_vec()),
        ))
    }

    async fn commit(&self, key: i64) -> Result<Option<Commit>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<CommitRow> = commits::table
            .filter(commits::validator.eq(self.me()))
            .filter(commits::epoch.eq(key))
            .select((commits::row_hash, commits::reveal_round, commits::commit_block))
            .first(&mut c)
            .await
            .optional()?;
        found.map(|row| commit_of(key, row)).transpose()
    }
}

/// A `validator.commits` row as read: row hash, reveal round, landing block.
type CommitRow = (Vec<u8>, i64, Option<i64>);

fn commit_of(key: i64, row: CommitRow) -> Result<Commit, EpochError> {
    let (row_hash, reveal_round, block) = row;
    Ok(Commit {
        key,
        row_hash: hash32(&row_hash)?,
        reveal_round: units(reveal_round)?,
        commit_block: block.map(units).transpose()?,
    })
}

async fn summary_of(
    c: &mut AsyncPgConnection,
    whose: Hotkey,
    key: i64,
) -> Result<Option<StoredSummary>, EpochError> {
    let found: Option<SummaryRow> = summaries::table
        .filter(summaries::validator.eq(whose.public_key().to_vec()))
        .filter(summaries::epoch.eq(key))
        .select(SUMMARY_COLUMNS)
        .first(c)
        .await
        .optional()?;
    found.map(stored).transpose()
}

/// `whose` latest summaries before epoch `key`, latest first, at most `limit`.
async fn summaries_before(
    c: &mut AsyncPgConnection,
    whose: Hotkey,
    key: i64,
    limit: usize,
) -> Result<Vec<StoredSummary>, EpochError> {
    let found: Vec<SummaryRow> = summaries::table
        .filter(summaries::validator.eq(whose.public_key().to_vec()))
        .filter(summaries::epoch.lt(key))
        .order(summaries::epoch.desc())
        .select(SUMMARY_COLUMNS)
        .limit(i64::try_from(limit).unwrap_or(1))
        .load(c)
        .await?;
    found.into_iter().map(stored).collect()
}

/// The reference validator, when one is named.
async fn reference_validator(c: &mut AsyncPgConnection) -> Result<Option<Hotkey>, EpochError> {
    let named: Option<Vec<u8>> =
        reference::table.select(reference::hotkey).first(c).await.optional()?;
    named.as_deref().map(hotkey).transpose()
}

/// The latest settled summary before `key` of the reference validator `named` (one with no
/// lines is settled by itself), among its last [`CHECKPOINT_LOOKBACK`].
async fn checkpoint(
    c: &mut AsyncPgConnection,
    named: Hotkey,
    key: i64,
) -> Result<Option<StoredSummary>, EpochError> {
    for summary in summaries_before(c, named, key, CHECKPOINT_LOOKBACK).await? {
        let lines = payout_lines(c, named, summary.key).await?;
        if settles(&summary, &lines)? {
            return Ok(Some(summary));
        }
    }
    Ok(None)
}

async fn earlier(
    c: &mut AsyncPgConnection,
    whose: Hotkey,
    summary: StoredSummary,
) -> Result<Earlier, EpochError> {
    let recorded = watermark(c, summary.key).await?;
    let to_seq =
        recorded.ok_or(EpochError::Corrupt("a stored summary without its watermark"))?.to_seq;
    let payouts = payout_lines(c, whose, summary.key).await?;
    Ok(Earlier { validator: whose, summary, to_seq, payouts })
}

/// [`EpochSource::start`] for validator `me` while `named` is the reference validator.
async fn start_of(
    c: &mut AsyncPgConnection,
    me: Hotkey,
    key: i64,
    named: Option<Hotkey>,
) -> Result<Option<Earlier>, EpochError> {
    // A stored close keeps the start it was built from, whatever was settled or named since.
    if let Some(mine) = summary_of(c, me, key).await? {
        let Some(named) = mine.previous else { return Ok(None) };
        let found = summary_of(c, named.validator, named.key).await?;
        let summary = found
            .filter(|summary| summary.hash == named.hash)
            .ok_or(EpochError::Corrupt("a stored summary's predecessor is not stored"))?;
        return earlier(c, named.validator, summary).await.map(Some);
    }
    let own = summaries_before(c, me, key, 1).await?.pop();
    // The reference starts from its own chain only.
    let checkpoint = match named.filter(|named| *named != me) {
        Some(named) => checkpoint(c, named, key).await?.map(|summary| (named, summary)),
        None => None,
    };
    let checked = checkpoint.as_ref().map(|(_, summary)| summary);
    let from_reference = starts_from_checkpoint(own.as_ref(), checked);
    match (own, checkpoint) {
        (_, Some((named, check))) if from_reference => earlier(c, named, check).await.map(Some),
        (Some(own), _) => earlier(c, me, own).await.map(Some),
        (None, _) => Ok(None),
    }
}

/// `whose` payout lines of epoch `key`, ascending by hotkey.
async fn payout_lines(
    conn: &mut AsyncPgConnection,
    whose: Hotkey,
    key: i64,
) -> Result<PayoutLines, EpochError> {
    let rows: Vec<PayoutTuple> = epoch_payouts::table
        .filter(epoch_payouts::validator.eq(whose.public_key().to_vec()))
        .filter(epoch_payouts::epoch.eq(key))
        .order(epoch_payouts::hotkey.asc())
        .select((
            epoch_payouts::uid,
            epoch_payouts::hotkey,
            epoch_payouts::claim,
            epoch_payouts::credited,
            epoch_payouts::carried,
            epoch_payouts::dust_written_off,
            epoch_payouts::idle_epochs,
            epoch_payouts::summary_hash,
        ))
        .load(conn)
        .await?;
    rows.into_iter().map(payout_line).collect()
}

/// One INSERT carries at most this many payout lines: ten bound columns each, under Postgres's
/// 65,535 parameters.
const INSERT_LINES_MAX: usize = 2_048;

// The queued advisory locks return `void`, which diesel cannot type: called as `... IS NULL`, a
// boolean Postgres evaluates only once the lock is granted (as the ledger calls its own).
diesel::define_sql_function! {
    fn pg_advisory_xact_lock(key: diesel::sql_types::BigInt)
        -> diesel::sql_types::Nullable<diesel::sql_types::Text>;
}
diesel::define_sql_function! {
    fn pg_advisory_xact_lock_shared(key: diesel::sql_types::BigInt)
        -> diesel::sql_types::Nullable<diesel::sql_types::Text>;
}
diesel::define_sql_function! {
    fn set_config(name: diesel::sql_types::Text, value: diesel::sql_types::Text,
                  local: diesel::sql_types::Bool) -> diesel::sql_types::Text;
}

/// How long a wait for a lock may last in a transaction of this crate (Postgres
/// `lock_timeout`), as the ledger's own: a write that stalls holds up the writes behind it for
/// this long and no longer, each then answering [`EpochError::Ledger`], which a caller retries.
pub(crate) const LOCK_WAIT: &str = "10s";

/// Bounds every lock wait of this transaction by [`LOCK_WAIT`].
pub(crate) async fn bound_lock_waits(conn: &mut AsyncPgConnection) -> Result<(), EpochError> {
    let _: String =
        diesel::select(set_config("lock_timeout", LOCK_WAIT, true)).get_result(conn).await?;
    Ok(())
}

/// A lock wait that ran out (SQLSTATE 55P03), named; anything else as it is.
pub(crate) fn busy(error: diesel::result::Error) -> EpochError {
    match &error {
        diesel::result::Error::DatabaseError(_, info)
            if info.message().contains("lock timeout") =>
        {
            EpochError::Ledger("busy: a lock was not granted in time, ask again".into())
        }
        _ => error.into(),
    }
}

/// The key of the lock on one validator's writes: the first 64 bits of the SHA-256 of a tag and
/// the hotkey.
fn writes_key(validator: Hotkey) -> i64 {
    let named = [b"sn46/validator-writes/".as_slice(), validator.public_key()].concat();
    let digest = sn46_hop::crypto::sha256(&named);
    i64::from_be_bytes(*digest.first_chunk::<8>().unwrap_or(&[0; 8]))
}

/// Takes, for this transaction, the lock under which one validator's summaries, payout lines
/// and verdicts are written: a write checks what is stored and then inserts, and two of them
/// (a retry racing the first, two controls) must not both pass the check. The wait is bounded
/// ([`LOCK_WAIT`]).
pub(crate) async fn lock_writes(
    conn: &mut AsyncPgConnection,
    validator: Hotkey,
) -> Result<(), EpochError> {
    bound_lock_waits(conn).await?;
    let lock = pg_advisory_xact_lock(writes_key(validator)).is_null();
    let _: bool = diesel::select(lock).get_result(conn).await.map_err(busy)?;
    Ok(())
}

/// Holds off, for this transaction, the writes of another validator (the reference): what a
/// summary is checked against, its latest settled summary, stays as it is until the summary is
/// stored. Shared, so the validators that start from it do not wait for each other.
async fn hold_writes_of(conn: &mut AsyncPgConnection, other: Hotkey) -> Result<(), EpochError> {
    let lock = pg_advisory_xact_lock_shared(writes_key(other)).is_null();
    let _: bool = diesel::select(lock).get_result(conn).await.map_err(busy)?;
    Ok(())
}

async fn insert_summary(
    c: &mut AsyncPgConnection,
    me: Hotkey,
    summary: &StoredSummary,
) -> Result<(), EpochError> {
    let previous = summary.previous;
    diesel::insert_into(summaries::table)
        .values((
            summaries::validator.eq(me.public_key().to_vec()),
            summaries::epoch.eq(summary.key),
            summaries::hash.eq(summary.hash.to_vec()),
            summaries::bytes.eq(&summary.bytes),
            summaries::signer_sig.eq(&summary.signature),
            // All three or none.
            summaries::previous_validator.eq(previous.map(|p| p.validator.public_key().to_vec())),
            summaries::previous_epoch.eq(previous.map(|p| p.key)),
            summaries::previous.eq(previous.map(|p| p.hash.to_vec())),
        ))
        .execute(c)
        .await?;
    Ok(())
}

fn payout_line(row: PayoutTuple) -> Result<([u8; 32], PayoutRow), EpochError> {
    let (uid, miner, claim, credited, carried, dust, idle, hash) = row;
    let owed = |v| Ok::<_, EpochError>(Owed::new(Units::new(units(v)?)));
    let idle = idle.map(|n| u32::try_from(n).map_err(|_| EpochError::Corrupt("an idle count")));
    Ok((
        hash32(&hash)?,
        PayoutRow {
            uid: Uid::new(u16::try_from(uid).map_err(|_| EpochError::Corrupt("uid"))?),
            hotkey: hotkey(&miner)?,
            claim: owed(claim)?,
            credited: Units::new(units(credited)?),
            carried: owed(carried)?,
            dust_written_off: owed(dust)?,
            idle_epochs: idle.transpose()?,
        },
    ))
}

impl EpochSource for PgSource {
    async fn watermark_at(&self, key: i64) -> Result<Option<Watermark>, EpochError> {
        watermark(&mut *self.store.conn().await?, key).await
    }

    async fn start(&self, key: i64) -> Result<Option<Earlier>, EpochError> {
        let mut c = self.store.conn().await?;
        let named = reference_validator(&mut c).await?;
        start_of(&mut c, self.validator, key, named).await
    }

    async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
        debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
        let listed = self.work_sets(from_seq, to_seq).await?;
        let mut c = self.store.conn().await?;
        if listed.is_empty() {
            // No work set in the range: epochs from before they were recorded.
            return settled_work(&mut c, from_seq, to_seq).await;
        }
        // Bounded by what the sets state before a byte of them is read: the rows of the
        // whole range, and each set as long as its rows make it.
        let rows = listed.iter().fold(0u64, |sum, set| sum.saturating_add(set.rows));
        if rows > WORK_ROWS_MAX as u64 {
            return Err(EpochError::Range("more settlements in one close than it reads"));
        }
        let sized = |set: &WorkSet| {
            (WORK_HEADER_LEN as u64).saturating_add(set.rows.saturating_mul(WORK_ROW_LEN as u64))
        };
        if listed.iter().any(|set| set.len != sized(set)) {
            return Err(EpochError::Corrupt("a work set does not hold the rows it states"));
        }
        let mut sets = Vec::with_capacity(listed.len());
        for set in listed {
            let blob: Vec<u8> = epoch_work::table
                .filter(epoch_work::epoch.eq(set.key))
                .select(epoch_work::blob)
                .first(&mut c)
                .await?;
            sets.push((set, blob));
        }
        tile(&sets, from_seq, to_seq)
    }

    async fn rate_cards(&self, versions: &[RateVersion]) -> Result<Vec<RateCard>, EpochError> {
        let stored = self.rate_card_bodies(versions).await?;
        stored.iter().map(|c| Ok(*parse_rate_file(&c.body, Reading::Stored)?.card())).collect()
    }

    async fn store_summary(&self, summary: &StoredSummary) -> Result<StoredSummary, EpochError> {
        let me = self.validator;
        let mut c = self.store.conn().await?;
        // Checked and stored in one step: under this validator's lock nothing of its own is
        // stored meanwhile, and READ COMMITTED reads what was committed before each lock.
        c.build_transaction()
            .read_committed()
            .run(async |c| {
                lock_writes(c, me).await?;
                if let Some(kept) = summary_of(c, me, summary.key).await? {
                    return Ok(kept);
                }
                // A chain grows at its tip: a later summary already covers this epoch's work.
                let tip = summaries_before(c, me, i64::MAX, 1).await?.pop();
                if tip.is_some_and(|tip| tip.key > summary.key) {
                    return Err(EpochError::NotTheStart);
                }
                let mark = watermark(c, summary.key).await?;
                if !mark.is_some_and(|mark| mark.work_recorded) {
                    return Err(EpochError::WorkPending);
                }
                names_its_work(summary, mark)?;
                // The start is the one the ledger gives now: the reference validator cannot
                // settle a newer checkpoint between this check and the insert.
                let named = reference_validator(c).await?;
                if let Some(named) = named.filter(|named| *named != me) {
                    hold_writes_of(c, named).await?;
                }
                follows(summary, start_of(c, me, summary.key, named).await?.as_ref())?;
                insert_summary(c, me, summary).await?;
                Ok(summary.clone())
            })
            .await
    }

    async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        summary_of(&mut *self.store.conn().await?, self.validator, key).await
    }

    async fn latest_summary(&self) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.store.conn().await?;
        Ok(summaries_before(&mut c, self.validator, i64::MAX, 1).await?.pop())
    }

    async fn insert_verdict(&self, v: &Verdict, at_ms: u64) -> Result<Verdict, EpochError> {
        let (me, at) = (self.me(), signed(at_ms, "time")?);
        let mut c = self.store.conn().await?;
        c.build_transaction()
            .read_committed()
            .run(async |c| {
                lock_writes(c, self.validator).await?;
                let latest: Option<(bool, String, Vec<u8>, i64)> = audit_verdicts::table
                    .filter(audit_verdicts::validator.eq(&me))
                    .filter(audit_verdicts::epoch.eq(v.key))
                    .filter(audit_verdicts::hash.eq(v.hash.to_vec()))
                    .order(audit_verdicts::id.desc())
                    .select((
                        audit_verdicts::ok,
                        audit_verdicts::reason,
                        audit_verdicts::auditor_sig,
                        audit_verdicts::at_ms,
                    ))
                    .first(c)
                    .await
                    .optional()?;
                // Only a newer verdict is appended: a retry or a late delivery changes nothing.
                if let Some((ok, reason, signature, stored_at)) = latest
                    && at <= stored_at
                {
                    return Ok(Verdict { key: v.key, hash: v.hash, ok, reason, signature });
                }
                diesel::insert_into(audit_verdicts::table)
                    .values((
                        audit_verdicts::validator.eq(&me),
                        audit_verdicts::epoch.eq(v.key),
                        audit_verdicts::hash.eq(v.hash.to_vec()),
                        audit_verdicts::ok.eq(v.ok),
                        audit_verdicts::reason.eq(&v.reason),
                        audit_verdicts::auditor_sig.eq(&v.signature),
                        audit_verdicts::at_ms.eq(at),
                    ))
                    .execute(c)
                    .await?;
                Ok(v.clone())
            })
            .await
    }

    async fn verdict(&self, key: i64, hash: &[u8; 32]) -> Result<Option<Verdict>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<(bool, String, Vec<u8>)> = audit_verdicts::table
            .filter(audit_verdicts::validator.eq(self.me()))
            .filter(audit_verdicts::epoch.eq(key))
            .filter(audit_verdicts::hash.eq(hash.to_vec()))
            .order(audit_verdicts::id.desc())
            .select((audit_verdicts::ok, audit_verdicts::reason, audit_verdicts::auditor_sig))
            .first(&mut c)
            .await
            .optional()?;
        Ok(found.map(|(ok, reason, signature)| Verdict { key, hash: *hash, ok, reason, signature }))
    }

    async fn store_payouts(
        &self,
        key: i64,
        summary_hash: &[u8; 32],
        rows: &[PayoutRow],
    ) -> Result<PayoutLines, EpochError> {
        let mut lines: PayoutLines = rows.iter().map(|row| (*summary_hash, *row)).collect();
        lines.sort_unstable_by_key(|(_, row)| row.hotkey);
        let whole = match self.summary_at(key).await? {
            Some(summary) => summary.hash == *summary_hash && settles(&summary, &lines)?,
            None => false,
        };
        let values = rows.iter().map(|row| self.payout_values(key, summary_hash, row));
        let values = values.collect::<Result<Vec<_>, EpochError>>()?;
        let mut c = self.store.conn().await?;
        // The whole settlement or none of it, once: a rerun after a crash finds its own lines;
        // anything else stored is a conflict, never added to.
        c.build_transaction()
            .read_committed()
            .run(async |c| {
                lock_writes(c, self.validator).await?;
                let stored = payout_lines(c, self.validator, key).await?;
                if !stored.is_empty() {
                    return same_payouts(stored, summary_hash, rows);
                }
                if !whole {
                    return Err(EpochError::NotTheSettlement);
                }
                for chunk in values.chunks(INSERT_LINES_MAX) {
                    diesel::insert_into(epoch_payouts::table).values(chunk).execute(c).await?;
                }
                Ok(lines)
            })
            .await
    }

    async fn payout_rows(&self, key: i64) -> Result<PayoutLines, EpochError> {
        payout_lines(&mut *self.store.conn().await?, self.validator, key).await
    }

    async fn record_commit(&self, commit: &Commit) -> Result<Commit, EpochError> {
        let values = (
            commits::validator.eq(self.me()),
            commits::epoch.eq(commit.key),
            commits::row_hash.eq(commit.row_hash.to_vec()),
            commits::reveal_round.eq(signed(commit.reveal_round, "reveal round")?),
        );
        let mut c = self.store.conn().await?;
        // Journalled before it is sent: where it landed is marked later. The insert waits for
        // a racing one of the same key, as long as any lock wait here.
        c.build_transaction()
            .read_committed()
            .run(async |c| {
                bound_lock_waits(c).await?;
                diesel::insert_into(commits::table)
                    .values(values)
                    .on_conflict_do_nothing()
                    .execute(c)
                    .await
                    .map_err(busy)
            })
            .await?;
        drop(c);
        self.commit(commit.key).await?.ok_or(EpochError::Corrupt("commit vanished"))
    }

    async fn commit_landed(&self, key: i64, block: u64) -> Result<Option<Commit>, EpochError> {
        let (me, block) = (self.me(), signed(block, "block")?);
        let mut c = self.store.conn().await?;
        // Read and marked in one step, the row locked between the two: the answer is the commit
        // as this call left it, landed, or none when none was journalled before the call.
        c.build_transaction()
            .read_committed()
            .run(async |c| {
                bound_lock_waits(c).await?;
                let found: Option<CommitRow> = commits::table
                    .filter(commits::validator.eq(&me))
                    .filter(commits::epoch.eq(key))
                    .select((commits::row_hash, commits::reveal_round, commits::commit_block))
                    .for_update()
                    .first(c)
                    .await
                    .optional()
                    .map_err(busy)?;
                let Some((row_hash, reveal_round, landed)) = found else { return Ok(None) };
                if landed.is_none() {
                    diesel::update(commits::table)
                        .filter(commits::validator.eq(&me))
                        .filter(commits::epoch.eq(key))
                        .set(commits::commit_block.eq(block))
                        .execute(c)
                        .await?;
                }
                commit_of(key, (row_hash, reveal_round, landed.or(Some(block)))).map(Some)
            })
            .await
    }

    async fn commit_at(&self, key: i64) -> Result<Option<Commit>, EpochError> {
        self.commit(key).await
    }
}

/// The miner side of one journal record.
pub(crate) fn work_of(bytes: &[u8]) -> Result<Work, EpochError> {
    // The journal keeps each settlement as its spool record (seq and body, checksummed).
    let spooled = SpoolRecord::from_bytes(bytes).map_err(|_| EpochError::Corrupt("record"))?;
    let Body::Settle(record) = spooled.body else {
        return Err(EpochError::Corrupt("a lease return in the settlement journal"));
    };
    let f = record.fields();
    let sn46_types::ids::Payee::Uid(uid) = f.payee else {
        return Err(EpochError::Corrupt("a house record owes a miner"));
    };
    let hotkey = f
        .slot
        .map(|slot| slot.hotkey)
        .ok_or(EpochError::Corrupt("a miner record without a slot"))?;
    Ok(Work {
        hotkey,
        uid,
        model: f.model,
        rate: f.rate_version,
        tokens: f.served.billed().0,
        pays: f.served.pays_miner(),
        owed: f.owed,
        provider: f.provider,
        speed: f.speed,
        expected_cached: f.expected_cached,
    })
}
