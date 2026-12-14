//! The ledger over Postgres, as the signer and the auditor read and write it: [`PgSource`] is
//! [`EpochSource`] on the `validator` schema (`epoch_watermarks`, `summaries`, `audit_verdicts`,
//! `epoch_payouts`). Each process connects with its own role: the signer `sn46_validator`, the
//! auditor `sn46_audit`.
//!
//! This is the schema of one validator: its tables are not keyed by a validator hotkey. Until the
//! per-validator migration (ADR 0026) a [`PgSource`] therefore
//! - holds one chain, the one of the hotkey it is made for: no reference checkpoint;
//! - records no work sets, so no close has a work hash;
//! - keeps no idle counts with the payout lines (they read back as none: zero);
//! - has no commit journal ([`EpochError::NotInSchema`]).

use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use sn46_ledger::schema::ledger::{rate_cards, settlements};
use sn46_ledger::schema::validator::{audit_verdicts, epoch_payouts, epoch_watermarks, summaries};
use sn46_types::ids::{Hotkey, RateVersion, Uid};
use sn46_types::record::{Body, SpoolRecord};
use sn46_types::units::{Owed, RateCard, Units};

use crate::EpochError;
use crate::feed::WORK_ROWS_MAX;
use crate::inputs::Work;
use crate::rates::{Reading, parse_rate_file};
use crate::source::{
    Commit, Earlier, EpochSource, PayoutLines, PayoutRow, Predecessor, RATE_CARDS_CITED_MAX,
    StoredSummary, Verdict, Watermark, follows, same_payouts,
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

/// A `validator.epoch_payouts` row as read: uid, hotkey, claim, credited, carried, dust, hash.
type PayoutTuple = (i32, Vec<u8>, i64, i64, i64, i64, Vec<u8>);

/// A `validator.summaries` row as read: epoch, hash, previous, bytes, signature.
type SummaryRow = (i64, Vec<u8>, Option<Vec<u8>>, Vec<u8>, Vec<u8>);

const SUMMARY_COLUMNS: (
    summaries::epoch,
    summaries::hash,
    summaries::previous,
    summaries::bytes,
    summaries::signer_sig,
) = (
    summaries::epoch,
    summaries::hash,
    summaries::previous,
    summaries::bytes,
    summaries::signer_sig,
);

fn hash32(bytes: &[u8]) -> Result<[u8; 32], EpochError> {
    bytes.try_into().map_err(|_| EpochError::Corrupt("a hash is not 32 bytes"))
}

fn units(v: i64) -> Result<u64, EpochError> {
    u64::try_from(v).map_err(|_| EpochError::Corrupt("a negative amount"))
}

fn signed(v: u64, what: &'static str) -> Result<i64, EpochError> {
    i64::try_from(v).map_err(|_| EpochError::Range(what))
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

    /// Records the watermark of the epoch `key` once; a second call answers with the first.
    pub async fn record_watermark(
        &self,
        key: i64,
        to_seq: u64,
        now_ms: u64,
    ) -> Result<Watermark, EpochError> {
        let mut c = self.conn().await?;
        diesel::insert_into(epoch_watermarks::table)
            .values((
                epoch_watermarks::epoch.eq(key),
                epoch_watermarks::to_seq.eq(signed(to_seq, "watermark")?),
                epoch_watermarks::recorded_ms.eq(signed(now_ms, "time")?),
            ))
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        drop(c);
        let stored = self.watermark(key).await?.ok_or(EpochError::Corrupt("watermark vanished"))?;
        Ok(stored)
    }

    async fn watermark(&self, key: i64) -> Result<Option<Watermark>, EpochError> {
        let mut c = self.conn().await?;
        let found: Option<i64> = epoch_watermarks::table
            .filter(epoch_watermarks::epoch.eq(key))
            .select(epoch_watermarks::to_seq)
            .first(&mut c)
            .await
            .optional()?;
        // This schema records no work sets (module doc).
        found.map(|seq| Ok(Watermark { to_seq: units(seq)?, work_recorded: false })).transpose()
    }
}

/// One validator's view of the ledger in Postgres.
#[derive(Debug, Clone)]
pub struct PgSource {
    store: Store,
    validator: Hotkey,
}

impl PgSource {
    /// A summary as read: its predecessor is the latest earlier summary with the stored hash, on
    /// this validator's chain (the only one this schema holds).
    async fn stored(&self, row: SummaryRow) -> Result<StoredSummary, EpochError> {
        let (key, hash, previous, bytes, signature) = row;
        let previous = match previous {
            None => None,
            Some(previous) => {
                let mut c = self.store.conn().await?;
                let found: Option<i64> = summaries::table
                    .filter(summaries::hash.eq(&previous))
                    .filter(summaries::epoch.lt(key))
                    .order(summaries::epoch.desc())
                    .select(summaries::epoch)
                    .first(&mut c)
                    .await
                    .optional()?;
                let key = found
                    .ok_or(EpochError::Corrupt("a stored summary's predecessor is not stored"))?;
                Some(Predecessor { validator: self.validator, key, hash: hash32(&previous)? })
            }
        };
        Ok(StoredSummary { key, hash: hash32(&hash)?, previous, bytes, signature })
    }

    /// The latest summary before epoch `key`.
    async fn summary_before(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<SummaryRow> = summaries::table
            .filter(summaries::epoch.lt(key))
            .order(summaries::epoch.desc())
            .select(SUMMARY_COLUMNS)
            .first(&mut c)
            .await
            .optional()?;
        drop(c);
        match found {
            Some(row) => self.stored(row).await.map(Some),
            None => Ok(None),
        }
    }
}

impl EpochSource for PgSource {
    async fn watermark_at(&self, key: i64) -> Result<Option<Watermark>, EpochError> {
        self.store.watermark(key).await
    }

    async fn start(&self, key: i64) -> Result<Option<Earlier>, EpochError> {
        let Some(summary) = self.summary_before(key).await? else { return Ok(None) };
        let watermark = self.store.watermark(summary.key).await?;
        let to_seq =
            watermark.ok_or(EpochError::Corrupt("a stored summary without its watermark"))?.to_seq;
        let payouts = self.payout_rows(summary.key).await?;
        Ok(Some(Earlier { validator: self.validator, summary, to_seq, payouts }))
    }

    async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
        debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
        let mut c = self.store.conn().await?;
        let rows: Vec<Vec<u8>> = settlements::table
            .filter(settlements::ledger_seq.gt(signed(from_seq, "watermark")?))
            .filter(settlements::ledger_seq.le(signed(to_seq, "watermark")?))
            .filter(settlements::payee_hotkey.is_not_null())
            .order(settlements::ledger_seq.asc())
            .select(settlements::record)
            // One more than a work set holds, so a larger epoch is seen and refused.
            .limit(i64::try_from(WORK_ROWS_MAX).unwrap_or(i64::MAX).saturating_add(1))
            .load(&mut c)
            .await?;
        if rows.len() > WORK_ROWS_MAX {
            return Err(EpochError::Range("more settlements in one epoch than a close reads"));
        }
        rows.iter().map(|bytes| work_of(bytes)).collect()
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
        let mut c = self.store.conn().await?;
        diesel::insert_into(summaries::table)
            .values((
                summaries::epoch.eq(summary.key),
                summaries::hash.eq(summary.hash.to_vec()),
                summaries::previous.eq(summary.previous.map(|p| p.hash.to_vec())),
                summaries::bytes.eq(&summary.bytes),
                summaries::signer_sig.eq(&summary.signature),
            ))
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        drop(c);
        self.summary_at(summary.key).await?.ok_or(EpochError::Corrupt("summary vanished"))
    }

    async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.store.conn().await?;
        let found: Option<SummaryRow> = summaries::table
            .filter(summaries::epoch.eq(key))
            .select(SUMMARY_COLUMNS)
            .first(&mut c)
            .await
            .optional()?;
        drop(c);
        match found {
            Some(row) => self.stored(row).await.map(Some),
            None => Ok(None),
        }
    }

    async fn latest_summary(&self) -> Result<Option<StoredSummary>, EpochError> {
        self.summary_before(i64::MAX).await
    }

    /// Only the `sn46_audit` role may insert one.
    async fn insert_verdict(&self, v: &Verdict, now_ms: u64) -> Result<(), EpochError> {
        let mut c = self.store.conn().await?;
        diesel::insert_into(audit_verdicts::table)
            .values((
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
                    epoch_payouts::epoch.eq(key),
                    epoch_payouts::uid.eq(i32::from(r.uid.get())),
                    epoch_payouts::hotkey.eq(r.hotkey.public_key().to_vec()),
                    epoch_payouts::claim.eq(signed(r.claim.units().get(), "claim")?),
                    epoch_payouts::credited.eq(signed(r.credited.get(), "credited")?),
                    epoch_payouts::carried.eq(signed(r.carried.units().get(), "carried")?),
                    epoch_payouts::dust_written_off
                        .eq(signed(r.dust_written_off.units().get(), "dust")?),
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
        // This schema keeps no idle counts (module doc): the lines are compared without them.
        let kept: Vec<PayoutRow> =
            rows.iter().map(|row| PayoutRow { idle_epochs: None, ..*row }).collect();
        same_payouts(self.payout_rows(key).await?, summary_hash, &kept)
    }

    async fn payout_rows(&self, key: i64) -> Result<PayoutLines, EpochError> {
        let mut c = self.store.conn().await?;
        let rows: Vec<PayoutTuple> = epoch_payouts::table
            .filter(epoch_payouts::epoch.eq(key))
            .order(epoch_payouts::hotkey.asc())
            .select((
                epoch_payouts::uid,
                epoch_payouts::hotkey,
                epoch_payouts::claim,
                epoch_payouts::credited,
                epoch_payouts::carried,
                epoch_payouts::dust_written_off,
                epoch_payouts::summary_hash,
            ))
            .load(&mut c)
            .await?;
        rows.into_iter()
            .map(|(uid, hotkey, claim, credited, carried, dust, hash)| {
                let owed = |v| Ok::<_, EpochError>(Owed::new(Units::new(units(v)?)));
                Ok((
                    hash32(&hash)?,
                    PayoutRow {
                        uid: Uid::new(u16::try_from(uid).map_err(|_| EpochError::Corrupt("uid"))?),
                        hotkey: Hotkey::from_public_key(hash32(&hotkey)?),
                        claim: owed(claim)?,
                        credited: Units::new(units(credited)?),
                        carried: owed(carried)?,
                        dust_written_off: owed(dust)?,
                        idle_epochs: None,
                    },
                ))
            })
            .collect()
    }

    async fn record_commit(&self, _: &Commit) -> Result<Commit, EpochError> {
        Err(EpochError::NotInSchema("the mode A commit journal"))
    }

    async fn commit_landed(&self, _: i64, _: u64) -> Result<Option<Commit>, EpochError> {
        Err(EpochError::NotInSchema("the mode A commit journal"))
    }

    /// Nothing is ever journalled in this schema.
    async fn commit_at(&self, _: i64) -> Result<Option<Commit>, EpochError> {
        Ok(None)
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
