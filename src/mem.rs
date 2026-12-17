//! The ledger in memory, with the rules of the per-validator ledger (ADR 0026): one watermark and
//! one work set per epoch for everyone, recorded in epoch order; insert-once summaries, payout
//! lines and commits, each validator's its own; a reference validator whose latest settled
//! summary a new or lagging validator starts from. It stands in for Postgres in the signer's and
//! the auditor's tests, and lets several validators share one ledger without a database.
//!
//! [`MemLedger`] is the ledger itself (what routers and control's boundary job write);
//! [`MemLedger::source`] is one validator's view of it, an [`EpochSource`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use sn46_types::ids::{Hotkey, RateVersion};
use sn46_types::units::RateCard;

use crate::EpochError;
use crate::feed::WORK_ROWS_MAX;
use crate::inputs::Work;
use crate::rates::{Reading, parse_rate_file};
use crate::source::{
    CHECKPOINT_LOOKBACK, Commit, Earlier, EpochSource, PayoutLines, PayoutRow,
    RATE_CARDS_CITED_MAX, StoredSummary, Verdict, Watermark, follows, names_its_work, same_payouts,
    settles, starts_from_checkpoint,
};

#[derive(Debug, Default)]
struct Books {
    /// The settlement journal: the entry at index `i` has ledger sequence `i + 1`.
    work: Vec<Work>,
    watermarks: BTreeMap<i64, Watermark>,
    /// Rate files as loaded, by version: read only when cited, as the ledger's are.
    cards: BTreeMap<u32, Vec<u8>>,
    reference: Option<Hotkey>,
    summaries: BTreeMap<(Hotkey, i64), StoredSummary>,
    payouts: BTreeMap<(Hotkey, i64), PayoutLines>,
    /// In the order they were written, each with the time it was given at.
    verdicts: Vec<(Hotkey, Verdict, u64)>,
    commits: BTreeMap<(Hotkey, i64), Commit>,
}

/// The shared ledger. Cloning shares it.
#[derive(Debug, Clone, Default)]
pub struct MemLedger {
    books: Arc<Mutex<Books>>,
}

impl MemLedger {
    fn books(&self) -> MutexGuard<'_, Books> {
        // A test that panicked while holding the lock has already failed; carry on reading.
        self.books.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Appends a miner settlement to the journal and answers with its ledger sequence.
    pub fn settle(&self, work: Work) -> u64 {
        let mut books = self.books();
        books.work.push(work);
        u64::try_from(books.work.len()).unwrap_or(u64::MAX)
    }

    /// Records the watermark of epoch `key` at the journal's end, with its work set, as the
    /// boundary job does; a second call answers with the first. Epochs are recorded in order: a
    /// boundary that was missed gets its watermark late, at the sequence of that later moment,
    /// but never after a later epoch got one ([`EpochError::WatermarkOrder`]).
    pub fn record_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        self.watermark(key, true)
    }

    /// The watermark of an epoch from before work sets were recorded: no work hash is in its
    /// summary. For a ledger seeded with the closes of that time.
    pub fn record_legacy_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        self.watermark(key, false)
    }

    fn watermark(&self, key: i64, work_recorded: bool) -> Result<Watermark, EpochError> {
        let mut books = self.books();
        if let Some(recorded) = books.watermarks.get(&key) {
            return Ok(*recorded);
        }
        if books.watermarks.last_key_value().is_some_and(|(latest, _)| *latest > key) {
            return Err(EpochError::WatermarkOrder);
        }
        let to_seq = u64::try_from(books.work.len()).unwrap_or(u64::MAX);
        let watermark = Watermark { to_seq, work_recorded };
        debug_assert!(books.watermarks.values().all(|earlier| earlier.to_seq <= to_seq));
        books.watermarks.insert(key, watermark);
        Ok(watermark)
    }

    /// Loads a rate file under `version`, as control does: its bytes, unread. Whether it was
    /// loaded: a version loads once.
    pub fn load_card(&self, version: u32, body: &[u8]) -> bool {
        let mut books = self.books();
        if books.cards.contains_key(&version) {
            return false;
        }
        books.cards.insert(version, body.to_vec());
        true
    }

    /// Names the reference validator: the one whose settled summaries others start from.
    pub fn set_reference(&self, validator: Hotkey) {
        self.books().reference = Some(validator);
    }

    /// The ledger as `validator` sees it.
    pub fn source(&self, validator: Hotkey) -> MemSource {
        MemSource { ledger: self.clone(), validator }
    }
}

/// One validator's view of a [`MemLedger`].
#[derive(Debug, Clone)]
pub struct MemSource {
    ledger: MemLedger,
    validator: Hotkey,
}

/// `whose` summaries before epoch `key`, latest first.
fn before(
    books: &Books,
    whose: Hotkey,
    key: i64,
) -> impl Iterator<Item = &StoredSummary> + use<'_> {
    books.summaries.range((whose, i64::MIN)..(whose, key)).rev().map(|(_, summary)| summary)
}

/// The reference validator's latest settled summary before `key` (one with no lines is settled
/// by itself), among its last [`CHECKPOINT_LOOKBACK`].
fn checkpoint(books: &Books, key: i64) -> Result<Option<(Hotkey, StoredSummary)>, EpochError> {
    let Some(reference) = books.reference else { return Ok(None) };
    for summary in before(books, reference, key).take(CHECKPOINT_LOOKBACK) {
        let lines = books.payouts.get(&(reference, summary.key)).map_or(&[][..], Vec::as_slice);
        if settles(summary, lines)? {
            return Ok(Some((reference, summary.clone())));
        }
    }
    Ok(None)
}

fn earlier(
    books: &Books,
    whose: Hotkey,
    summary: StoredSummary,
) -> Result<Option<Earlier>, EpochError> {
    let watermark = books
        .watermarks
        .get(&summary.key)
        .ok_or(EpochError::Corrupt("a stored summary without its watermark"))?;
    let payouts = books.payouts.get(&(whose, summary.key)).cloned().unwrap_or_default();
    let to_seq = watermark.to_seq;
    Ok(Some(Earlier { validator: whose, summary, to_seq, payouts }))
}

/// [`EpochSource::start`] for validator `me`.
fn start_of(books: &Books, me: Hotkey, key: i64) -> Result<Option<Earlier>, EpochError> {
    // A stored close keeps the start it was built from, whatever was settled or named since.
    if let Some(mine) = books.summaries.get(&(me, key)) {
        let Some(named) = mine.previous else { return Ok(None) };
        let found = books.summaries.get(&(named.validator, named.key));
        let summary = found
            .filter(|summary| summary.hash == named.hash)
            .ok_or(EpochError::Corrupt("a stored summary's predecessor is not stored"))?;
        return earlier(books, named.validator, summary.clone());
    }
    let own = before(books, me, key).next().cloned();
    let checkpoint = checkpoint(books, key)?.filter(|(reference, _)| *reference != me);
    let checked = checkpoint.as_ref().map(|(_, summary)| summary);
    let from_reference = starts_from_checkpoint(own.as_ref(), checked);
    match (own, checkpoint) {
        (_, Some((reference, check))) if from_reference => earlier(books, reference, check),
        (Some(own), _) => earlier(books, me, own),
        (None, _) => Ok(None),
    }
}

impl EpochSource for MemSource {
    async fn watermark_at(&self, key: i64) -> Result<Option<Watermark>, EpochError> {
        Ok(self.ledger.books().watermarks.get(&key).copied())
    }

    async fn start(&self, key: i64) -> Result<Option<Earlier>, EpochError> {
        start_of(&self.ledger.books(), self.validator, key)
    }

    async fn work(&self, from_seq: u64, to_seq: u64) -> Result<Vec<Work>, EpochError> {
        debug_assert!(from_seq <= to_seq, "watermarks never run backwards");
        let books = self.ledger.books();
        let index = |seq: u64| usize::try_from(seq).unwrap_or(usize::MAX).min(books.work.len());
        let rows = books.work.get(index(from_seq)..index(to_seq)).unwrap_or_default();
        if rows.len() > WORK_ROWS_MAX {
            return Err(EpochError::Range("more settlements in one epoch than a close reads"));
        }
        Ok(rows.to_vec())
    }

    async fn rate_cards(&self, versions: &[RateVersion]) -> Result<Vec<RateCard>, EpochError> {
        if versions.len() > RATE_CARDS_CITED_MAX {
            return Err(EpochError::TooManyCards { cited: versions.len() });
        }
        let wanted: BTreeSet<u32> = versions.iter().map(|version| version.get()).collect();
        let books = self.ledger.books();
        let bodies = wanted.iter().filter_map(|version| books.cards.get(version));
        bodies.map(|body| Ok(*parse_rate_file(body, Reading::Stored)?.card())).collect()
    }

    async fn store_summary(&self, summary: &StoredSummary) -> Result<StoredSummary, EpochError> {
        let mut books = self.ledger.books();
        let place = (self.validator, summary.key);
        if let Some(kept) = books.summaries.get(&place) {
            return Ok(kept.clone());
        }
        // A chain grows at its tip: a later summary already covers this epoch's work.
        if before(&books, self.validator, i64::MAX).next().is_some_and(|tip| tip.key > summary.key)
        {
            return Err(EpochError::NotTheStart);
        }
        // A watermark without its work set is one of before: its summary, seeded, has no hash.
        names_its_work(summary, books.watermarks.get(&summary.key).copied())?;
        follows(summary, start_of(&books, self.validator, summary.key)?.as_ref())?;
        books.summaries.insert(place, summary.clone());
        Ok(summary.clone())
    }

    async fn summary_at(&self, key: i64) -> Result<Option<StoredSummary>, EpochError> {
        Ok(self.ledger.books().summaries.get(&(self.validator, key)).cloned())
    }

    async fn latest_summary(&self) -> Result<Option<StoredSummary>, EpochError> {
        Ok(before(&self.ledger.books(), self.validator, i64::MAX).next().cloned())
    }

    async fn insert_verdict(&self, verdict: &Verdict, at_ms: u64) -> Result<Verdict, EpochError> {
        let mut books = self.ledger.books();
        let on_it = |(whose, v, _): &&(Hotkey, Verdict, u64)| {
            *whose == self.validator && v.key == verdict.key && v.hash == verdict.hash
        };
        if let Some((_, latest, at)) = books.verdicts.iter().rfind(on_it)
            && at_ms <= *at
        {
            return Ok(latest.clone());
        }
        books.verdicts.push((self.validator, verdict.clone(), at_ms));
        Ok(verdict.clone())
    }

    async fn verdict(&self, key: i64, hash: &[u8; 32]) -> Result<Option<Verdict>, EpochError> {
        let books = self.ledger.books();
        let mut mine = books
            .verdicts
            .iter()
            .filter(|(whose, v, _)| *whose == self.validator && v.key == key && v.hash == *hash);
        Ok(mine.next_back().map(|(_, verdict, _)| verdict.clone()))
    }

    async fn store_payouts(
        &self,
        key: i64,
        summary_hash: &[u8; 32],
        rows: &[PayoutRow],
    ) -> Result<PayoutLines, EpochError> {
        let mut books = self.ledger.books();
        let place = (self.validator, key);
        if let Some(stored) = books.payouts.get(&place).filter(|lines| !lines.is_empty()) {
            return same_payouts(stored.clone(), summary_hash, rows);
        }
        let mut lines: PayoutLines = rows.iter().map(|row| (*summary_hash, *row)).collect();
        lines.sort_unstable_by_key(|(_, row)| row.hotkey);
        let whole = match books.summaries.get(&place) {
            Some(summary) => summary.hash == *summary_hash && settles(summary, &lines)?,
            None => false,
        };
        if !whole {
            return Err(EpochError::NotTheSettlement);
        }
        books.payouts.insert(place, lines.clone());
        Ok(lines)
    }

    async fn payout_rows(&self, key: i64) -> Result<PayoutLines, EpochError> {
        let books = self.ledger.books();
        Ok(books.payouts.get(&(self.validator, key)).cloned().unwrap_or_default())
    }

    async fn record_commit(&self, commit: &Commit) -> Result<Commit, EpochError> {
        let mut books = self.ledger.books();
        // Journalled before it is sent: where it landed is marked later.
        let fresh = Commit { commit_block: None, ..*commit };
        Ok(*books.commits.entry((self.validator, commit.key)).or_insert(fresh))
    }

    async fn commit_landed(&self, key: i64, block: u64) -> Result<Option<Commit>, EpochError> {
        let mut books = self.ledger.books();
        let Some(journalled) = books.commits.get_mut(&(self.validator, key)) else {
            return Ok(None);
        };
        journalled.commit_block = journalled.commit_block.or(Some(block));
        Ok(Some(*journalled))
    }

    async fn commit_at(&self, key: i64) -> Result<Option<Commit>, EpochError> {
        Ok(self.ledger.books().commits.get(&(self.validator, key)).copied())
    }
}
