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
use sn46_hop::crypto::sha256;
use sn46_ledger::schema::ledger::{rate_cards, settlements};
use sn46_ledger::schema::validator::{
    audit_verdicts, commits, epoch_payouts, epoch_watermarks, epoch_work, reference, summaries,
};
use sn46_types::ids::{Hotkey, RateVersion, Uid};
use sn46_types::record::{Body, SpoolRecord};
use sn46_types::units::{Owed, RateCard, Units};

use crate::EpochError;
use crate::feed::{WORK_ROWS_MAX, decode_work};
use crate::inputs::Work;
use crate::rates::{Reading, parse_rate_file};
use crate::source::{
    CHECKPOINT_LOOKBACK, Commit, Earlier, EpochSource, PayoutLines, PayoutRow, Predecessor,
    RATE_CARDS_CITED_MAX, StoredSummary, Verdict, Watermark, follows, has_lines, same_payouts,
    starts_from_checkpoint,
};

/// The most work sets one close reads: the epochs a lagging validator may cover in one close.
pub const WORK_SETS_MAX: usize = 1_024;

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

/// A `validator.epoch_work` row as read: from, to, row count, blob, SHA-256.
type WorkSetRow = (i64, i64, i64, Vec<u8>, Vec<u8>);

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

/// The work of the work sets `sets` (ascending by epoch), which must tile `(from_seq, to_seq]`
/// and each match its stored hash and row count.
fn tiled(sets: Vec<WorkSetRow>, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
    let mut work = Vec::new();
    let mut covered = from_seq;
    for (from, to, rows, blob, hash) in sets {
        if units(from)? != covered {
            return Err(EpochError::Corrupt("the work sets do not tile the range of the close"));
        }
        if sha256(&blob) != hash32(&hash)? {
            return Err(EpochError::Corrupt("a work set does not match its hash"));
        }
        let set =
            decode_work(&blob).map_err(|_| EpochError::Corrupt("a work set does not read"))?;
        if i64::try_from(set.len()).ok() != Some(rows) {
            return Err(EpochError::Corrupt("a work set does not hold the rows it states"));
        }
        if work.len().saturating_add(set.len()) > WORK_ROWS_MAX {
            return Err(EpochError::Range("more settlements in one close than it reads"));
        }
        work.extend(set);
        covered = units(to)?;
    }
    if covered != to_seq {
        return Err(EpochError::Corrupt("the work sets do not tile the range of the close"));
    }
    Ok(work)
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

    async fn summary_of(
        &self,
        whose: Hotkey,
        key: i64,
    ) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<SummaryRow> = summaries::table
            .filter(summaries::validator.eq(whose.public_key().to_vec()))
            .filter(summaries::epoch.eq(key))
            .select(SUMMARY_COLUMNS)
            .first(&mut c)
            .await
            .optional()?;
        found.map(stored).transpose()
    }

    /// `whose` latest summaries before epoch `key`, latest first, at most `limit`.
    async fn summaries_before(
        &self,
        whose: Hotkey,
        key: i64,
        limit: usize,
    ) -> Result<Vec<StoredSummary>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Vec<SummaryRow> = summaries::table
            .filter(summaries::validator.eq(whose.public_key().to_vec()))
            .filter(summaries::epoch.lt(key))
            .order(summaries::epoch.desc())
            .select(SUMMARY_COLUMNS)
            .limit(i64::try_from(limit).unwrap_or(1))
            .load(&mut c)
            .await?;
        found.into_iter().map(stored).collect()
    }

    async fn payouts_of(&self, whose: Hotkey, key: i64) -> Result<PayoutLines, EpochError> {
        let mut c = self.store.conn().await?;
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
            .load(&mut c)
            .await?;
        rows.into_iter().map(payout_line).collect()
    }

    /// The reference validator's latest settled summary before `key` (one with no lines is
    /// settled by itself), among its last [`CHECKPOINT_LOOKBACK`]. None for the reference itself.
    async fn checkpoint(&self, key: i64) -> Result<Option<(Hotkey, StoredSummary)>, EpochError> {
        let mut c = self.store.conn().await?;
        let named: Option<Vec<u8>> =
            reference::table.select(reference::hotkey).first(&mut c).await.optional()?;
        drop(c);
        let Some(named) = named else { return Ok(None) };
        let named = hotkey(&named)?;
        if named == self.validator {
            return Ok(None);
        }
        for summary in self.summaries_before(named, key, CHECKPOINT_LOOKBACK).await? {
            let lines = self.payouts_of(named, summary.key).await?;
            if lines.iter().any(|(hash, _)| *hash == summary.hash) || !has_lines(&summary)? {
                return Ok(Some((named, summary)));
            }
        }
        Ok(None)
    }

    async fn earlier(&self, whose: Hotkey, summary: StoredSummary) -> Result<Earlier, EpochError> {
        let mut c = self.store.conn().await?;
        let recorded = watermark(&mut c, summary.key).await?;
        drop(c);
        let to_seq =
            recorded.ok_or(EpochError::Corrupt("a stored summary without its watermark"))?.to_seq;
        let payouts = self.payouts_of(whose, summary.key).await?;
        Ok(Earlier { validator: whose, summary, to_seq, payouts })
    }

    async fn commit(&self, key: i64) -> Result<Option<Commit>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<(Vec<u8>, i64, Option<i64>)> = commits::table
            .filter(commits::validator.eq(self.me()))
            .filter(commits::epoch.eq(key))
            .select((commits::row_hash, commits::reveal_round, commits::commit_block))
            .first(&mut c)
            .await
            .optional()?;
        let Some((row_hash, reveal_round, block)) = found else { return Ok(None) };
        Ok(Some(Commit {
            key,
            row_hash: hash32(&row_hash)?,
            reveal_round: units(reveal_round)?,
            commit_block: block.map(units).transpose()?,
        }))
    }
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
        // A stored close keeps the start it was built from, whatever was settled or named since.
        if let Some(mine) = self.summary_of(self.validator, key).await? {
            let Some(named) = mine.previous else { return Ok(None) };
            let found = self.summary_of(named.validator, named.key).await?;
            let summary = found
                .filter(|summary| summary.hash == named.hash)
                .ok_or(EpochError::Corrupt("a stored summary's predecessor is not stored"))?;
            return self.earlier(named.validator, summary).await.map(Some);
        }
        let own = self.summaries_before(self.validator, key, 1).await?.pop();
        let checkpoint = self.checkpoint(key).await?;
        let checked = checkpoint.as_ref().map(|(_, summary)| summary);
        let from_reference = starts_from_checkpoint(own.as_ref(), checked);
        match (own, checkpoint) {
            (_, Some((named, check))) if from_reference => {
                self.earlier(named, check).await.map(Some)
            }
            (Some(own), _) => self.earlier(self.validator, own).await.map(Some),
            (None, _) => Ok(None),
        }
    }

    async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
        debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
        let mut c = self.store.conn().await?;
        let sets: Vec<WorkSetRow> = epoch_work::table
            .filter(epoch_work::from_seq.ge(signed(from_seq, "watermark")?))
            .filter(epoch_work::to_seq.le(signed(to_seq, "watermark")?))
            .order(epoch_work::epoch.asc())
            .select((
                epoch_work::from_seq,
                epoch_work::to_seq,
                epoch_work::rows_count,
                epoch_work::blob,
                epoch_work::sha256,
            ))
            // One more than a close reads, so a longer range is seen and refused.
            .limit(i64::try_from(WORK_SETS_MAX).unwrap_or(i64::MAX).saturating_add(1))
            .load(&mut c)
            .await?;
        if sets.len() > WORK_SETS_MAX {
            return Err(EpochError::Range("more work sets in one close than it reads"));
        }
        if sets.is_empty() {
            // No work set in the range: epochs from before they were recorded.
            return settled_work(&mut c, from_seq, to_seq).await;
        }
        tiled(sets, from_seq, to_seq)
    }

    /// `version = ANY(...)`: the cards a close cites, never every card (the price check loads a
    /// version an epoch per cost-plus model, so the table only grows).
    async fn rate_cards(&self, versions: &[RateVersion]) -> Result<Vec<RateCard>, EpochError> {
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
        let bodies: Vec<Vec<u8>> = rate_cards::table
            .filter(rate_cards::version.eq_any(wanted))
            .order(rate_cards::version.asc())
            .select(rate_cards::body)
            .load(&mut c)
            .await?;
        debug_assert!(bodies.len() <= versions.len(), "one card per version");
        bodies.iter().map(|b| Ok(*parse_rate_file(b, Reading::Stored)?.card())).collect()
    }

    async fn store_summary(&self, summary: &StoredSummary) -> Result<StoredSummary, EpochError> {
        if let Some(kept) = self.summary_at(summary.key).await? {
            return Ok(kept);
        }
        follows(summary, self.start(summary.key).await?.as_ref())?;
        let previous = summary.previous;
        let mut c = self.store.conn().await?;
        diesel::insert_into(summaries::table)
            .values((
                summaries::validator.eq(self.me()),
                summaries::epoch.eq(summary.key),
                summaries::hash.eq(summary.hash.to_vec()),
                summaries::bytes.eq(&summary.bytes),
                summaries::signer_sig.eq(&summary.signature),
                // All three or none.
                summaries::previous_validator
                    .eq(previous.map(|p| p.validator.public_key().to_vec())),
                summaries::previous_epoch.eq(previous.map(|p| p.key)),
                summaries::previous.eq(previous.map(|p| p.hash.to_vec())),
            ))
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        drop(c);
        self.summary_at(summary.key).await?.ok_or(EpochError::Corrupt("summary vanished"))
    }

    async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        self.summary_of(self.validator, key).await
    }

    async fn latest_summary(&self) -> Result<Option<StoredSummary>, EpochError> {
        Ok(self.summaries_before(self.validator, i64::MAX, 1).await?.pop())
    }

    async fn insert_verdict(&self, v: &Verdict, now_ms: u64) -> Result<(), EpochError> {
        let mut c = self.store.conn().await?;
        diesel::insert_into(audit_verdicts::table)
            .values((
                audit_verdicts::validator.eq(self.me()),
                audit_verdicts::epoch.eq(v.key),
                audit_verdicts::hash.eq(v.hash.to_vec()),
                audit_verdicts::ok.eq(v.ok),
                audit_verdicts::reason.eq(&v.reason),
                audit_verdicts::auditor_sig.eq(&v.signature),
                audit_verdicts::at_ms.eq(signed(now_ms, "time")?),
            ))
            .execute(&mut c)
            .await?;
        Ok(())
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
        let values = rows
            .iter()
            .map(|r| {
                Ok((
                    epoch_payouts::validator.eq(self.me()),
                    epoch_payouts::epoch.eq(key),
                    epoch_payouts::uid.eq(i32::from(r.uid.get())),
                    epoch_payouts::hotkey.eq(r.hotkey.public_key().to_vec()),
                    epoch_payouts::claim.eq(signed(r.claim.units().get(), "claim")?),
                    epoch_payouts::credited.eq(signed(r.credited.get(), "credited")?),
                    epoch_payouts::carried.eq(signed(r.carried.units().get(), "carried")?),
                    epoch_payouts::dust_written_off
                        .eq(signed(r.dust_written_off.units().get(), "dust")?),
                    epoch_payouts::idle_epochs.eq(r.idle_epochs.map(i64::from)),
                    epoch_payouts::summary_hash.eq(summary_hash.to_vec()),
                ))
            })
            .collect::<Result<Vec<_>, EpochError>>()?;
        let mut c = self.store.conn().await?;
        diesel::insert_into(epoch_payouts::table)
            .values(values)
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        drop(c);
        // A rerun after a crash finds its own lines; anything else is a conflict, never success.
        same_payouts(self.payout_rows(key).await?, summary_hash, rows)
    }

    async fn payout_rows(&self, key: i64) -> Result<PayoutLines, EpochError> {
        self.payouts_of(self.validator, key).await
    }

    async fn record_commit(&self, commit: &Commit) -> Result<Commit, EpochError> {
        let mut c = self.store.conn().await?;
        // Journalled before it is sent: where it landed is marked later.
        diesel::insert_into(commits::table)
            .values((
                commits::validator.eq(self.me()),
                commits::epoch.eq(commit.key),
                commits::row_hash.eq(commit.row_hash.to_vec()),
                commits::reveal_round.eq(signed(commit.reveal_round, "reveal round")?),
            ))
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        drop(c);
        self.commit(commit.key).await?.ok_or(EpochError::Corrupt("commit vanished"))
    }

    async fn commit_landed(&self, key: i64, block: u64) -> Result<Option<Commit>, EpochError> {
        let mut c = self.store.conn().await?;
        diesel::update(commits::table)
            .filter(commits::validator.eq(self.me()))
            .filter(commits::epoch.eq(key))
            .filter(commits::commit_block.is_null())
            .set(commits::commit_block.eq(signed(block, "block")?))
            .execute(&mut c)
            .await?;
        drop(c);
        self.commit(key).await
    }

    async fn commit_at(&self, key: i64) -> Result<Option<Commit>, EpochError> {
        self.commit(key).await
    }
}

/// The miner side of one journal record.
fn work_of(bytes: &[u8]) -> Result<Work, EpochError> {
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
