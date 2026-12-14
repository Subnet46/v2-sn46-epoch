//! The ledger as the signer and the auditor read it, and the validator tables they write
//! (`validator.epoch_watermarks`, `summaries`, `audit_verdicts`, `epoch_payouts`). Each process
//! connects with its own role: the signer `sn46_validator`, the auditor `sn46_audit`.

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
use crate::inputs::{Balance, Work};
use crate::rates::{Reading, parse_rate_file};

/// The most settlements one close reads: far above an epoch's work at RouterPlus scale (about
/// 2,000 requests a minute for six hours is 720,000).
pub const WORK_ROWS_MAX: i64 = 4_000_000;
/// The most rate cards one close may cite: the payout core's bound on the cards one summary is
/// checked against, so a close that could not be audited is refused before it is built.
pub const RATE_CARDS_CITED_MAX: usize = sn46_payout::RATES_MAX;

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

/// One summary as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSummary {
    pub key: i64,
    pub hash: [u8; 32],
    pub previous: Option<[u8; 32]>,
    pub bytes: Vec<u8>,
    pub signature: Vec<u8>,
}

/// One line of `validator.epoch_payouts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayoutRow {
    pub uid: Uid,
    pub hotkey: Hotkey,
    pub claim: Owed,
    pub credited: Units,
    pub carried: Owed,
    pub dust_written_off: Owed,
}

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

    /// Records the watermark of the epoch `key` once; a second call returns the first value.
    pub async fn record_watermark(
        &self,
        key: i64,
        to_seq: u64,
        now_ms: u64,
    ) -> Result<u64, EpochError> {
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
        let stored =
            self.watermark_at(key).await?.ok_or(EpochError::Corrupt("watermark vanished"))?;
        Ok(stored)
    }

    /// The watermark recorded for `key`.
    pub async fn watermark_at(&self, key: i64) -> Result<Option<u64>, EpochError> {
        let mut c = self.conn().await?;
        let found: Option<i64> = epoch_watermarks::table
            .filter(epoch_watermarks::epoch.eq(key))
            .select(epoch_watermarks::to_seq)
            .first(&mut c)
            .await
            .optional()?;
        found.map(units).transpose()
    }

    /// The latest watermark recorded before `key`, as (key, to_seq).
    pub async fn watermark_before(&self, key: i64) -> Result<Option<(i64, u64)>, EpochError> {
        let mut c = self.conn().await?;
        let found: Option<(i64, i64)> = epoch_watermarks::table
            .filter(epoch_watermarks::epoch.lt(key))
            .order(epoch_watermarks::epoch.desc())
            .select((epoch_watermarks::epoch, epoch_watermarks::to_seq))
            .first(&mut c)
            .await
            .optional()?;
        found.map(|(k, seq)| Ok((k, units(seq)?))).transpose()
    }

    /// Every miner settlement in `(from_seq, to_seq]`, in journal order, those that owe nothing
    /// included: the auditor recomputes each, so a record that should owe and says 0 is found.
    pub async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
        debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
        let mut c = self.conn().await?;
        let rows: Vec<Vec<u8>> = settlements::table
            .filter(settlements::ledger_seq.gt(signed(from_seq, "watermark")?))
            .filter(settlements::ledger_seq.le(signed(to_seq, "watermark")?))
            .filter(settlements::payee_hotkey.is_not_null())
            .order(settlements::ledger_seq.asc())
            .select(settlements::record)
            .limit(WORK_ROWS_MAX)
            .load(&mut c)
            .await?;
        if i64::try_from(rows.len()).unwrap_or(i64::MAX) >= WORK_ROWS_MAX {
            return Err(EpochError::Range("more settlements in one epoch than a close reads"));
        }
        rows.iter().map(|bytes| work_of(bytes)).collect()
    }

    /// The rate cards with these versions, ascending by version: the ones a close cites, never
    /// every card (the price check loads a version an epoch per cost-plus model, so the table
    /// only grows). A version the ledger does not hold is left out; the caller knows what it
    /// asked for. At most [`RATE_CARDS_CITED_MAX`] versions.
    pub async fn rate_cards_cited(
        &self,
        versions: &[RateVersion],
    ) -> Result<Vec<RateCard>, EpochError> {
        if versions.len() > RATE_CARDS_CITED_MAX {
            return Err(EpochError::TooManyCards { cited: versions.len() });
        }
        if versions.is_empty() {
            return Ok(Vec::new());
        }
        // The column is a positive `INTEGER`: a version past it is one the ledger cannot hold.
        let wanted: Vec<i32> =
            versions.iter().filter_map(|version| i32::try_from(version.get()).ok()).collect();
        let mut c = self.conn().await?;
        let bodies: Vec<Vec<u8>> = rate_cards::table
            .filter(rate_cards::version.eq_any(wanted))
            .order(rate_cards::version.asc())
            .select(rate_cards::body)
            .load(&mut c)
            .await?;
        debug_assert!(bodies.len() <= versions.len(), "one card per version");
        bodies.iter().map(|b| Ok(*parse_rate_file(b, Reading::Stored)?.card())).collect()
    }

    /// The balances the settlement of epoch `key` carried forward (its payout lines).
    pub async fn balances_after(&self, key: i64) -> Result<Vec<Balance>, EpochError> {
        let mut c = self.conn().await?;
        let rows: Vec<(i32, Vec<u8>, i64)> = epoch_payouts::table
            .filter(epoch_payouts::epoch.eq(key))
            .select((epoch_payouts::uid, epoch_payouts::hotkey, epoch_payouts::carried))
            .load(&mut c)
            .await?;
        rows.into_iter()
            .map(|(uid, hotkey, carried)| {
                Ok(Balance {
                    hotkey: Hotkey::from_public_key(hash32(&hotkey)?),
                    uid: Uid::new(u16::try_from(uid).map_err(|_| EpochError::Corrupt("uid"))?),
                    carried: Owed::new(Units::new(units(carried)?)),
                })
            })
            .collect()
    }

    /// Whether the epoch `key` has been settled (its payout lines written).
    pub async fn settled(&self, key: i64) -> Result<bool, EpochError> {
        let mut c = self.conn().await?;
        let n: i64 = epoch_payouts::table
            .filter(epoch_payouts::epoch.eq(key))
            .count()
            .get_result(&mut c)
            .await?;
        Ok(n > 0)
    }

    pub async fn store_summary(&self, s: &StoredSummary) -> Result<(), EpochError> {
        let mut c = self.conn().await?;
        diesel::insert_into(summaries::table)
            .values((
                summaries::epoch.eq(s.key),
                summaries::hash.eq(s.hash.to_vec()),
                summaries::previous.eq(s.previous.map(|p| p.to_vec())),
                summaries::bytes.eq(&s.bytes),
                summaries::signer_sig.eq(&s.signature),
            ))
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        Ok(())
    }

    /// The summary of epoch `key`.
    pub async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.conn().await?;
        let found: Option<SummaryRow> = summaries::table
            .filter(summaries::epoch.eq(key))
            .select((
                summaries::epoch,
                summaries::hash,
                summaries::previous,
                summaries::bytes,
                summaries::signer_sig,
            ))
            .first(&mut c)
            .await
            .optional()?;
        found.map(stored).transpose()
    }

    /// The latest summary before epoch `key`.
    pub async fn summary_before(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        let mut c = self.conn().await?;
        let found: Option<SummaryRow> = summaries::table
            .filter(summaries::epoch.lt(key))
            .order(summaries::epoch.desc())
            .select((
                summaries::epoch,
                summaries::hash,
                summaries::previous,
                summaries::bytes,
                summaries::signer_sig,
            ))
            .first(&mut c)
            .await
            .optional()?;
        found.map(stored).transpose()
    }

    /// The auditor's verdict: only the `sn46_audit` role may insert one.
    pub async fn insert_verdict(&self, v: &Verdict, now_ms: u64) -> Result<(), EpochError> {
        let mut c = self.conn().await?;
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

    /// The latest verdict on summary `hash` of epoch `key`.
    pub async fn verdict(&self, key: i64, hash: &[u8; 32]) -> Result<Option<Verdict>, EpochError> {
        let mut c = self.conn().await?;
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

    /// Writes the settlement of epoch `key`, once.
    pub async fn store_payouts(
        &self,
        key: i64,
        summary_hash: &[u8; 32],
        rows: &[PayoutRow],
    ) -> Result<(), EpochError> {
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
        let mut c = self.conn().await?;
        diesel::insert_into(epoch_payouts::table)
            .values(values)
            .on_conflict_do_nothing()
            .execute(&mut c)
            .await?;
        // A rerun after a crash finds its own lines; anything else is a conflict, never success.
        let stored = self.payout_rows(key).await?;
        let mut expected = rows.to_vec();
        expected.sort_unstable_by_key(|r| r.hotkey);
        if stored.iter().map(|(_, r)| *r).collect::<Vec<_>>() != expected
            || stored.iter().any(|(hash, _)| hash != summary_hash)
        {
            return Err(EpochError::Corrupt("other payout lines are stored for this epoch"));
        }
        Ok(())
    }

    /// The payout lines of epoch `key`, each with the summary hash it settled, by hotkey.
    pub async fn payout_rows(&self, key: i64) -> Result<Vec<([u8; 32], PayoutRow)>, EpochError> {
        let mut c = self.conn().await?;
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
                    },
                ))
            })
            .collect()
    }
}

/// An auditor's verdict on one summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    pub key: i64,
    pub hash: [u8; 32],
    pub ok: bool,
    pub reason: String,
    pub signature: Vec<u8>,
}

impl Verdict {
    /// The bytes the auditor signs: a domain tag, the epoch key, the hash and the outcome.
    pub fn signed_bytes(key: i64, hash: &[u8; 32], ok: bool) -> Vec<u8> {
        let mut out = b"sn46/audit-verdict/v1".to_vec();
        out.extend_from_slice(&key.to_be_bytes());
        out.extend_from_slice(hash);
        out.push(u8::from(ok));
        out
    }
}

fn stored(row: SummaryRow) -> Result<StoredSummary, EpochError> {
    let (key, hash, previous, bytes, signature) = row;
    Ok(StoredSummary {
        key,
        hash: hash32(&hash)?,
        previous: previous.map(|p| hash32(&p)).transpose()?,
        bytes,
        signature,
    })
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
