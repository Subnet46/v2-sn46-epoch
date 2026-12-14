//! The ledger as one validator sees it, as one trait (ADR 0026): what the signer, the auditor and
//! a close read, and what they write. Two implementations: `store::PgSource` over Postgres
//! (feature `postgres`) and [`crate::mem::MemLedger`] in memory, held to one contract by
//! `tests/sources.rs`.
//!
//! Watermarks, work and rate cards are the same for every validator. Summaries, verdicts, payout
//! lines and the mode A commit journal are each validator's own: every validator keeps its own
//! hash chain, and a summary names its predecessor by validator, epoch and hash, because two
//! validators can hold the same summary bytes and still have been paid differently for them.
//!
//! Writes are insert-once and answer with what is stored, so a retry is safe and a caller sees
//! at once when something else was stored first.

use sn46_payout::summary::IdleBefore;
use sn46_types::epoch::EpochSummary;
use sn46_types::ids::{Hotkey, RateVersion, Uid};
use sn46_types::units::{Owed, RateCard, Units};

use crate::EpochError;
use crate::inputs::{Balance, Work};

/// How many of the reference validator's latest summaries are looked through for a settled one
/// when a close starts: it has at most a planned and a sent summary unsettled at once.
pub const CHECKPOINT_LOOKBACK: usize = 4;

/// The most rate cards one close may cite: the payout core's bound on the cards one summary is
/// checked against, so a close that could not be audited is refused before it is built.
pub const RATE_CARDS_CITED_MAX: usize = sn46_payout::RATES_MAX;

/// The watermark recorded for one epoch: the same for every validator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermark {
    /// The highest ledger sequence number the epoch covers.
    pub to_seq: u64,
    /// Whether the work set was recorded with it. An epoch closed before work sets were recorded
    /// has none, and its summary carries no work hash (`EpochSummary::work`).
    pub work_recorded: bool,
}

/// The summary another one follows: whose chain it is on, its epoch key and its hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Predecessor {
    pub validator: Hotkey,
    pub key: i64,
    pub hash: [u8; 32],
}

/// One summary as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSummary {
    pub key: i64,
    pub hash: [u8; 32],
    /// The summary it was built on; `None` for the first of a ledger.
    pub previous: Option<Predecessor>,
    pub bytes: Vec<u8>,
    pub signature: Vec<u8>,
}

/// One payout line of a settled epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayoutRow {
    pub uid: Uid,
    pub hotkey: Hotkey,
    pub claim: Owed,
    pub credited: Units,
    pub carried: Owed,
    pub dust_written_off: Owed,
    /// How many epochs in a row the hotkey was owed nothing, after this one (the dust rule).
    /// `None` on a line stored before the counts were: it counts as zero.
    pub idle_epochs: Option<u32>,
}

impl PayoutRow {
    /// Whether the line's amounts add up as a settlement's do (`sn46_payout::carry`): the credit
    /// pays the claim up to the claim, and what is left of the claim is carried forward or
    /// written off, to the unit, and whole: the dust rule writes off the whole balance or none of
    /// it (`sn46_payout::summary`), never a part. A credit above the claim is the miner's to
    /// keep and carries nothing back.
    pub fn accounts_for_its_claim(&self) -> bool {
        let applied = Owed::new(self.credited.min(self.claim.units()));
        let kept = self.carried.checked_add(self.dust_written_off);
        let split = self.carried > Owed::ZERO && self.dust_written_off > Owed::ZERO;
        !split && kept.is_some() && kept == self.claim.checked_sub(applied)
    }
}

/// The payout lines of one epoch, each with the summary hash it settled, ascending by hotkey.
pub type PayoutLines = Vec<([u8; 32], PayoutRow)>;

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

/// A mode A commit, journalled before it is sent and marked when it landed, so a restart before
/// the reveal keeps the commit instead of burning over it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Commit {
    pub key: i64,
    pub row_hash: [u8; 32],
    pub reveal_round: u64,
    /// The block the commit landed in, once known.
    pub commit_block: Option<u64>,
}

/// The summary a close follows, the watermark it ended at, and its settlement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Earlier {
    /// Whose chain the summary is on, and so whose row's credits its settlement is checked
    /// against: the closing validator's own, or the reference validator's (a checkpoint).
    pub validator: Hotkey,
    pub summary: StoredSummary,
    pub to_seq: u64,
    /// That validator's payout lines for it; empty until it is settled.
    pub payouts: PayoutLines,
}

impl Earlier {
    /// How a summary built on this one names it.
    pub const fn predecessor(&self) -> Predecessor {
        Predecessor { validator: self.validator, key: self.summary.key, hash: self.summary.hash }
    }

    fn parsed(&self) -> Result<EpochSummary, EpochError> {
        EpochSummary::parse(&self.summary.bytes)
            .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))
    }

    /// The balances its settlement carried forward. A summary with no lines carries nothing and
    /// has no payout lines; one with lines must be settled first ([`EpochError::Unsettled`]),
    /// whole: lines that are not its settlement ([`settles`]: one short, another hotkey, another
    /// hash, amounts that do not add up) are [`EpochError::Corrupt`], never carried in part.
    pub fn balances(&self) -> Result<Vec<Balance>, EpochError> {
        if self.parsed()?.miners.is_empty() {
            return Ok(Vec::new());
        }
        if self.payouts.is_empty() {
            return Err(EpochError::Unsettled);
        }
        if !settles(&self.summary, &self.payouts)? {
            return Err(EpochError::Corrupt(
                "the payout lines are not the settlement of the start",
            ));
        }
        let carried =
            |row: &PayoutRow| Balance { hotkey: row.hotkey, uid: row.uid, carried: row.carried };
        Ok(self.payouts.iter().map(|(_, row)| carried(row)).collect())
    }

    /// The idle counts its settlement left, for the dust rule of the settlement after it: from
    /// the stored lines, so a signer that restarts settles as one that never stopped. A line
    /// without a count starts from zero.
    pub fn idle_before(&self) -> Result<IdleBefore, EpochError> {
        let counts = self
            .payouts
            .iter()
            .filter_map(|(_, row)| row.idle_epochs.map(|idle| (row.hotkey, idle)))
            .collect();
        IdleBefore::new(self.parsed()?.claim_epoch, counts)
            .map_err(|_| EpochError::Corrupt("stored payout lines are not one per hotkey"))
    }
}

/// Whether a close starts from the reference validator's checkpoint rather than from the
/// validator's own latest summary: when there is one and it is the newer.
pub fn starts_from_checkpoint(
    own: Option<&StoredSummary>,
    checkpoint: Option<&StoredSummary>,
) -> bool {
    match (own, checkpoint) {
        (Some(own), Some(checkpoint)) => checkpoint.key > own.key,
        (None, Some(_)) => true,
        (_, None) => false,
    }
}

/// Whether `summary` may be stored for a close that starts at `start`: it names exactly that
/// predecessor, in what is stored beside it and in the signed bytes themselves (all zero for the
/// first), and its signed range begins where that one ended (at 0 for the first), so the chain
/// neither skips a settlement nor takes one twice. A source checks this before it stores, so no
/// chain forks from a summary the ledger did not give, and the stored chain is the signed one.
pub fn follows(summary: &StoredSummary, start: Option<&Earlier>) -> Result<(), EpochError> {
    let signed = EpochSummary::parse(&summary.bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    let named = start.map_or([0; 32], |earlier| earlier.summary.hash);
    let from_seq = start.map_or(0, |earlier| earlier.to_seq);
    if summary.previous == start.map(Earlier::predecessor)
        && signed.previous == named
        && signed.watermarks.from_seq() == from_seq
    {
        Ok(())
    } else {
        Err(EpochError::NotTheStart)
    }
}

/// Whether `summary` may be stored over its epoch's recorded `watermark`: it names a work hash
/// exactly when the epoch has a work set, so the stored bytes are the ones every rebuild
/// gives (a close gathered before the set was recorded carries none, and the set recorded
/// meanwhile no longer matches it: [`EpochError::NotTheStart`]). No watermark yet is
/// [`EpochError::WorkPending`].
pub fn names_its_work(
    summary: &StoredSummary,
    watermark: Option<Watermark>,
) -> Result<(), EpochError> {
    let watermark = watermark.ok_or(EpochError::WorkPending)?;
    let signed = EpochSummary::parse(&summary.bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    if signed.work.is_some() == watermark.work_recorded {
        Ok(())
    } else {
        Err(EpochError::NotTheStart)
    }
}

/// Whether `lines` are the whole settlement of `summary`: one line for each of its miner lines,
/// for the same hotkey, UID and claim, each naming the summary's hash and each accounting for
/// its claim to the unit ([`PayoutRow::accounts_for_its_claim`]). A summary without lines is
/// settled by no lines. A part of a settlement is not one, and neither is one whose amounts do
/// not add up: the balances a later close starts from are every line's.
pub fn settles(
    summary: &StoredSummary,
    lines: &[([u8; 32], PayoutRow)],
) -> Result<bool, EpochError> {
    let signed = EpochSummary::parse(&summary.bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    let mut owed: Vec<_> = signed.miners.iter().map(|m| (m.hotkey, m.uid, m.claim)).collect();
    let mut paid: Vec<_> = lines.iter().map(|(_, row)| (row.hotkey, row.uid, row.claim)).collect();
    owed.sort_unstable();
    paid.sort_unstable();
    let named = lines.iter().all(|(hash, _)| *hash == summary.hash);
    Ok(owed == paid && named && lines.iter().all(|(_, row)| row.accounts_for_its_claim()))
}

/// `stored` when it is exactly `rows` (in any order) settling `summary_hash`: what a write of
/// payout lines answers. Anything else stored is a conflict, never success.
pub fn same_payouts(
    stored: PayoutLines,
    summary_hash: &[u8; 32],
    rows: &[PayoutRow],
) -> Result<PayoutLines, EpochError> {
    let mut expected = rows.to_vec();
    expected.sort_unstable_by_key(|row| row.hotkey);
    let same_rows = stored.iter().map(|(_, row)| row).eq(expected.iter());
    if !same_rows || stored.iter().any(|(hash, _)| hash != summary_hash) {
        return Err(EpochError::OtherPayouts);
    }
    debug_assert_eq!(stored.len(), rows.len());
    Ok(stored)
}

/// The ledger as one validator sees it.
#[allow(async_fn_in_trait, reason = "used with concrete sources; Send is checked where spawned")]
pub trait EpochSource {
    /// The watermark recorded for the epoch `key`; `None` until the boundary job recorded it
    /// (a close waits and asks again).
    async fn watermark_at(&self, key: i64) -> Result<Option<Watermark>, EpochError>;
    /// Where the close of epoch `key` starts. Once this validator stored its summary of `key`:
    /// the predecessor that summary names, for ever (a restart and the auditor rebuild the same
    /// bytes). Before: its own latest summary before `key`, or the reference validator's latest
    /// settled one when that is newer (a new or lagging validator starts from it). With neither,
    /// `None`: the close starts at the ledger's first settlement and carries nothing.
    async fn start(&self, key: i64) -> Result<Option<Earlier>, EpochError>;
    /// Every miner settlement in `(from_seq, to_seq]`, in journal order, those that owe nothing
    /// included. At most `feed::WORK_ROWS_MAX`.
    async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError>;
    /// The rate cards with these versions, ascending by version; a version the ledger does not
    /// hold is left out. Never every card. At most [`RATE_CARDS_CITED_MAX`] versions
    /// ([`EpochError::TooManyCards`]).
    async fn rate_cards(&self, versions: &[RateVersion]) -> Result<Vec<RateCard>, EpochError>;
    /// Stores this validator's summary of an epoch once and answers with what is stored: the
    /// first one, on a repeat. Refused unless it follows the epoch's [`Self::start`] as that is
    /// when the summary is stored (its predecessor, and its signed range beginning where that
    /// one ended), and when the validator already holds a summary of a later epoch: that one
    /// covers this epoch's work, so a chain only grows at its tip
    /// ([`EpochError::NotTheStart`]). Refused, too, while the epoch's watermark waits for its
    /// work set ([`EpochError::WorkPending`]: the boundary job is still building it; ask again):
    /// the summaries signed without a work set are those a ledger was seeded with, no others.
    async fn store_summary(&self, summary: &StoredSummary) -> Result<StoredSummary, EpochError>;
    /// This validator's summary of epoch `key`.
    async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError>;
    /// This validator's latest summary.
    async fn latest_summary(&self) -> Result<Option<StoredSummary>, EpochError>;
    /// Adds a verdict on one of this validator's summaries (the auditor's key only), given at
    /// `at_ms`: the auditor's clock when it decided, chosen once and the same on every retry
    /// (through the endpoint it travels in the signed request, `Request::InsertVerdict`; the
    /// time a try was signed at orders nothing). Answers with the latest verdict stored on that
    /// summary. A verdict is appended only when it is
    /// newer than the latest one stored for the same epoch and hash, `at_ms` strictly above
    /// that one's: a retry, or a delayed delivery that arrives after a newer verdict, appends
    /// nothing and is answered with the one that stands. Check and append are one step per
    /// validator, so two deliveries cannot both pass.
    async fn insert_verdict(&self, verdict: &Verdict, at_ms: u64) -> Result<Verdict, EpochError>;
    /// The latest verdict on this validator's summary `hash` of epoch `key`.
    async fn verdict(&self, key: i64, hash: &[u8; 32]) -> Result<Option<Verdict>, EpochError>;
    /// Writes this validator's settlement of epoch `key` once, whole, and answers with the
    /// stored lines; other lines already stored are an error ([`EpochError::OtherPayouts`]), and
    /// so are lines that are not one per line of its summary `summary_hash` of that epoch
    /// ([`EpochError::NotTheSettlement`]).
    async fn store_payouts(
        &self,
        key: i64,
        summary_hash: &[u8; 32],
        rows: &[PayoutRow],
    ) -> Result<PayoutLines, EpochError>;
    /// This validator's payout lines of epoch `key`; empty until it is settled.
    async fn payout_rows(&self, key: i64) -> Result<PayoutLines, EpochError>;
    /// Journals this validator's mode A commit of epoch `key` before it is sent, once, and
    /// answers with what is journalled: the first one, on a repeat.
    async fn record_commit(&self, commit: &Commit) -> Result<Commit, EpochError>;
    /// Marks the journalled commit of epoch `key` landed at `block` and answers with it: the
    /// first block, on a repeat. `None` when no commit is journalled.
    async fn commit_landed(&self, key: i64, block: u64) -> Result<Option<Commit>, EpochError>;
    /// The journalled commit of epoch `key`.
    async fn commit_at(&self, key: i64) -> Result<Option<Commit>, EpochError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(n: u8, idle: Option<u32>) -> PayoutRow {
        PayoutRow {
            uid: Uid::new(u16::from(n)),
            hotkey: Hotkey::from_public_key([n; 32]),
            claim: Owed::new(Units::new(100)),
            credited: Units::new(60),
            carried: Owed::new(Units::new(40)),
            dust_written_off: Owed::ZERO,
            idle_epochs: idle,
        }
    }

    #[test]
    fn stored_payout_lines_answer_only_the_same_write() {
        let hash = [5; 32];
        let stored: PayoutLines = vec![(hash, row(1, Some(0))), (hash, row(2, Some(3)))];
        let again = [row(2, Some(3)), row(1, Some(0))];
        assert_eq!(same_payouts(stored.clone(), &hash, &again), Ok(stored.clone()));
        let refused = Err(EpochError::OtherPayouts);
        assert_eq!(same_payouts(stored.clone(), &[6; 32], &again), refused, "another summary");
        assert_eq!(same_payouts(stored.clone(), &hash, &again[..1]), refused, "fewer lines");
        let other_idle = [row(2, Some(4)), row(1, Some(0))];
        assert_eq!(same_payouts(stored, &hash, &other_idle), refused, "another idle count");
        assert_eq!(same_payouts(Vec::new(), &hash, &[]), Ok(Vec::new()));
    }

    #[test]
    fn a_payout_line_accounts_for_its_claim_to_the_unit() {
        let line = |credited: u64, carried: u64, dust: u64| PayoutRow {
            credited: Units::new(credited),
            carried: Owed::new(Units::new(carried)),
            dust_written_off: Owed::new(Units::new(dust)),
            ..row(1, None)
        };
        // Of a claim of 100: paid in part and the rest carried, or written off, or paid whole.
        assert!(line(60, 40, 0).accounts_for_its_claim());
        assert!(line(60, 0, 40).accounts_for_its_claim());
        assert!(line(100, 0, 0).accounts_for_its_claim());
        assert!(line(0, 100, 0).accounts_for_its_claim());
        // A credit above the claim pays it whole and carries nothing back.
        assert!(line(250, 0, 0).accounts_for_its_claim());
        assert!(!line(250, 150, 0).accounts_for_its_claim());
        // Nothing credited and nothing carried: the claim is gone.
        assert!(!line(0, 0, 0).accounts_for_its_claim());
        assert!(!line(60, 39, 0).accounts_for_its_claim(), "a unit lost");
        assert!(!line(60, 41, 0).accounts_for_its_claim(), "a unit made");
        assert!(!line(60, 40, 40).accounts_for_its_claim(), "carried and written off both");
        assert!(!line(60, u64::MAX, 41).accounts_for_its_claim(), "no wrapping to the claim");
        // Codex pass 3: the 40 left is carried or written off whole, never split.
        assert!(!line(60, 20, 20).accounts_for_its_claim(), "split between carry and write-off");
        assert!(!line(0, 1, 99).accounts_for_its_claim(), "split between carry and write-off");
    }
}
