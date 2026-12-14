//! What control's boundary job writes to the ledger, as functions over a connection of the role
//! `sn46_feed` (ADR 0026); the job itself, and its clock, are control's.
//!
//! At each epoch boundary the job records the epoch's watermark and then its work set, in three
//! steps, each its own transaction:
//!
//! 1. **The journal's top, under the ledger's epoch lock.** The lock is held for that one read and
//!    nothing else: with it no settlement is in flight, so every settlement up to the top is
//!    committed and none will ever appear at or below it. Routers wait for one index lookup.
//! 2. **The watermarks.** Each epoch without one gets its watermark at that top, or lower, so that
//!    the reference validator's next close can read what it covers. That close reads every set from
//!    where it starts (the reference's latest stored summary, settled or not; with none, the newest
//!    summary any validator stored; with none at all, the journal's start) to its own watermark,
//!    and must stay within every bound a close and its settlement meet ([`CloseBudget::CLOSE`]):
//!    the endpoint's and the close's [`WORK_ROWS_MAX`] miner settlements; [`CLOSE_SETS_MAX`]
//!    non-empty work sets, so its read through the endpoint takes at most
//!    `wire::CLOSE_READ_REQUESTS_MAX` requests, which with its audit's fits one minute of the
//!    endpoint's rate; the payout core's 64 model lines per miner (one per rate version it is owed
//!    under); the cards a close may cite; 4,096 summary lines (the start summary's, each of which
//!    may carry a balance in, and each other miner owed), the credits a settlement takes; and the
//!    summary's 32 MiB, bounded from above per line and model line. So a new watermark goes no
//!    further than the last miner settlement before the first that would take that close past one
//!    of them, and once `CLOSE_SETS_MAX` non-empty sets lie above the start it stays where the one
//!    before it is (an empty set). Epochs are recorded in order, each once. When the job was away
//!    over one or more boundaries it records, on its return, every boundary it missed, oldest
//!    first. Whatever lies beyond stays in the journal; once the reference closes, the next
//!    boundary takes it, up to a full budget, so a backlog of any size drains one budget per close,
//!    and while the reference does not close the boundaries record empty sets. The bound counts
//!    from the reference's latest stored summary, not from the settled checkpoint another validator
//!    starts from: while the reference's latest summary is unsettled, or another validator's own
//!    chain lags, that validator's close can span more and is refused (`EpochError::Range`) until a
//!    later start. Since only the reference's close is kept within the budget, a validator is named
//!    the reference only while its own next close is within it ([`reference_can_close`]), and
//!    control checks the one named at every start: watermarks recorded before the budget (a
//!    migrated ledger's) are not within it by construction.
//! 3. **The work sets**, one transaction each, of every watermark that waits for one: the
//!    settlements between two recorded watermarks never change, so they are read and encoded with
//!    no lock held, and only the insert itself waits its turn among the ledger's writers.
//!
//! So the work sets tile the journal: no settlement is skipped, none is claimed twice (the
//! ledger checks both on every insert). A watermark whose work set is not built yet (a crash
//! between the steps, a build that failed) is finished by the next call or by
//! [`backfill_work`]; until then no summary is stored for its epoch
//! ([`EpochError::WorkPending`]).
//!
//! Every transaction here is READ COMMITTED: each statement reads what the writers before it
//! committed, as the ledger's ordering of watermark and work-set writers expects.

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use sn46_hop::crypto::sha256;
use sn46_ledger::schema::ledger::settlements;
use sn46_ledger::schema::validator::{epoch_watermarks, epoch_work, reference, summaries};
use sn46_ledger::settle::EPOCH_LOCK;

use std::collections::{BTreeMap, BTreeSet};

use sn46_types::epoch::{EpochSummary, SUMMARY_BYTES_MAX, SUMMARY_LINES_MAX};
use sn46_types::ids::{Hotkey, RateVersion};
use sn46_types::units::Owed;

use crate::EpochError;
use crate::feed::wire::CLOSE_SETS_MAX;
use crate::feed::{WORK_ROWS_MAX, encode_work};
use crate::inputs::Work;
use crate::source::{RATE_CARDS_CITED_MAX, Watermark};
use crate::store::{
    bound_lock_waits, busy, lock_writes, settled_work, signed, units, watermark, work_of,
};

/// The most boundaries recorded in one call (a return after a longer outage is refused by name,
/// [`EpochError::Backlog`], and is an operator's to look at), and the most work sets one call
/// builds.
pub const BACKLOG_MAX: usize = 64;

/// The advisory lock key of the boundary recorders ("sn46" in ASCII, then "boun"): held while
/// watermarks are recorded, by nothing else. Routers never take it.
const RECORDERS_LOCK: i64 = 0x736e_3436_626f_756e;

// The queued advisory lock returns `void`, which diesel cannot type: called as `... IS NULL`, a
// boolean Postgres evaluates only once the lock is granted (as the ledger calls it).
diesel::define_sql_function! {
    fn pg_advisory_xact_lock(key: BigInt) -> Nullable<Text>;
}

/// The journal's top with no settlement in flight: everything up to it is committed, and
/// nothing will be added at or below it. The epoch lock is held for this read only.
async fn committed_top(conn: &mut AsyncPgConnection) -> Result<u64, EpochError> {
    conn.build_transaction()
        .read_committed()
        .run(async |conn| {
            bound_lock_waits(conn).await?;
            let lock = pg_advisory_xact_lock(EPOCH_LOCK).is_null();
            let _: bool = diesel::select(lock).get_result(conn).await.map_err(busy)?;
            let top: Option<i64> = settlements::table
                .select(diesel::dsl::max(settlements::ledger_seq))
                .first(conn)
                .await?;
            units(top.unwrap_or(0))
        })
        .await
}

/// What one close of the reference validator may read, and the summary it builds and settles may
/// hold: the bounds the boundary job keeps above where that close starts. Each is one a close,
/// the endpoint, the payout core or a settlement enforces; together they are every limit a close
/// meets, so a close within them is never refused for its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseBudget {
    /// Miner settlements: at most [`WORK_ROWS_MAX`], what one close reads.
    pub rows: usize,
    /// Non-empty work sets: at most [`CLOSE_SETS_MAX`], so that the read through the endpoint
    /// takes at most `wire::CLOSE_READ_REQUESTS_MAX` requests.
    pub sets: usize,
    /// Rate versions one miner is owed under: at most the payout core's `MODEL_LINES_MAX` (64),
    /// one model line each (a version is one model's).
    pub model_lines: usize,
    /// Rate versions cited by the close's work: at most [`RATE_CARDS_CITED_MAX`].
    pub cards: usize,
    /// Lines of the summary: the miners its start summary has lines for (each may carry a balance
    /// in) and every other miner owed in the range. At most [`SUMMARY_LINES_MAX`] and the payout
    /// core's `CREDITS_MAX` (4,096): settling reads one credit per line, and refuses more.
    pub lines: usize,
    /// The summary's canonical bytes, bounded from above by [`summary_bytes_bound`]: at most
    /// [`SUMMARY_BYTES_MAX`], what a summary may be.
    pub bytes: usize,
}

impl CloseBudget {
    /// The bounds of a close: the endpoint's, the close's, the payout core's and a settlement's.
    pub const CLOSE: Self = Self {
        rows: WORK_ROWS_MAX,
        sets: CLOSE_SETS_MAX,
        model_lines: sn46_payout::MODEL_LINES_MAX,
        cards: RATE_CARDS_CITED_MAX,
        lines: if sn46_payout::summary::CREDITS_MAX < SUMMARY_LINES_MAX {
            sn46_payout::summary::CREDITS_MAX
        } else {
            SUMMARY_LINES_MAX
        },
        bytes: SUMMARY_BYTES_MAX,
    };

    /// Each bound at least 1 and at most [`Self::CLOSE`]'s: a tighter one is for tests.
    fn within_close(self) -> Self {
        let clamp = |v: usize, max: usize| v.clamp(1, max);
        Self {
            rows: clamp(self.rows, Self::CLOSE.rows),
            sets: clamp(self.sets, Self::CLOSE.sets),
            model_lines: clamp(self.model_lines, Self::CLOSE.model_lines),
            cards: clamp(self.cards, Self::CLOSE.cards),
            lines: clamp(self.lines, Self::CLOSE.lines),
            bytes: clamp(self.bytes, Self::CLOSE.bytes),
        }
    }
}

/// The most canonical bytes of a summary's fields other than its lines (top-ups are off: none).
const SUMMARY_HEAD_BYTES: usize = 640;
/// The most canonical bytes of one line of a summary without its model lines.
const SUMMARY_LINE_BYTES: usize = 240;
/// The most canonical bytes of one model line.
const SUMMARY_MODEL_LINE_BYTES: usize = 280;

/// An upper bound on the canonical bytes of a summary with `lines` lines and `model_lines` model
/// lines in all, whatever their values (each number at its largest): what [`CloseBudget::bytes`]
/// bounds.
pub fn summary_bytes_bound(lines: usize, model_lines: usize) -> usize {
    let lines = lines.saturating_mul(SUMMARY_LINE_BYTES);
    let models = model_lines.saturating_mul(SUMMARY_MODEL_LINE_BYTES);
    SUMMARY_HEAD_BYTES.saturating_add(lines).saturating_add(models)
}

/// Miner settlements one read of [`reach`] loads.
const SCAN_PAGE: usize = 16_384;

/// Where a close starts: the watermark it reads from, and the miners its start summary has lines
/// for (each may carry a balance into the close, so keep a line in its summary).
struct Start {
    seq: u64,
    carried: BTreeSet<Hotkey>,
}

/// What a close from a [`Start`] holds so far, settlement by settlement.
struct Tally<'a> {
    start: &'a Start,
    rows: usize,
    cards: BTreeSet<RateVersion>,
    /// The rate versions each miner is owed under in the range: its model lines.
    owed: BTreeMap<Hotkey, BTreeSet<RateVersion>>,
    /// Lines of the summary: the start's and every other miner owed.
    lines: usize,
    model_lines: usize,
}

impl<'a> Tally<'a> {
    fn new(start: &'a Start) -> Self {
        let lines = start.carried.len();
        let (cards, owed) = (BTreeSet::new(), BTreeMap::new());
        Self { start, rows: 0, cards, owed, lines, model_lines: 0 }
    }

    /// Takes `work` in if the close stays within `budget` with it; else changes nothing.
    fn admit(&mut self, work: &Work, budget: CloseBudget) -> bool {
        let new_card = !self.cards.contains(&work.rate);
        // A settlement that owes nothing adds no line and no model line (`inputs::miner_inputs`).
        let owes = work.owed != Owed::ZERO;
        let mine = self.owed.get(&work.hotkey);
        let new_line = owes && !mine.is_some_and(|mine| mine.contains(&work.rate));
        let new_miner = owes && mine.is_none() && !self.start.carried.contains(&work.hotkey);
        let lines = self.lines.saturating_add(usize::from(new_miner));
        let model_lines = self.model_lines.saturating_add(usize::from(new_line));
        if self.rows >= budget.rows
            || (new_card && self.cards.len() >= budget.cards)
            || (new_line && mine.map_or(0, BTreeSet::len) >= budget.model_lines)
            || (new_miner && self.lines >= budget.lines)
            || summary_bytes_bound(lines, model_lines) > budget.bytes
        {
            return false;
        }
        if new_line {
            self.owed.entry(work.hotkey).or_default().insert(work.rate);
        }
        self.cards.insert(work.rate);
        self.rows = self.rows.saturating_add(1);
        (self.lines, self.model_lines) = (lines, model_lines);
        true
    }
}

/// How far a close from `start` can read, the journal committed up to `top`, within `budget`
/// (all of it but the work sets, which [`mark`] counts): `top`, or the last miner settlement
/// before the first that would take the close past one of its bounds. Reads at most
/// `budget.rows` settlements and one more, in pages, as the close reads them (`store::work_of`:
/// the role reads a settlement's record, not its columns).
async fn reach(
    conn: &mut AsyncPgConnection,
    start: &Start,
    top: u64,
    budget: CloseBudget,
) -> Result<u64, EpochError> {
    let mut tally = Tally::new(start);
    let mut last = start.seq;
    let page_max = i64::try_from(SCAN_PAGE).unwrap_or(i64::MAX);
    while last < top {
        let page: Vec<(i64, Vec<u8>)> = settlements::table
            .filter(settlements::ledger_seq.gt(signed(last, "watermark")?))
            .filter(settlements::ledger_seq.le(signed(top, "watermark")?))
            .filter(settlements::payee_hotkey.is_not_null())
            .order(settlements::ledger_seq.asc())
            .select((settlements::ledger_seq, settlements::record))
            .limit(page_max)
            .load(conn)
            .await?;
        let whole = page.len() < SCAN_PAGE;
        for (seq, record) in page {
            if !tally.admit(&work_of(&record)?, budget) {
                return Ok(last);
            }
            last = units(seq)?;
        }
        if whole {
            break;
        }
    }
    Ok(top)
}

/// Where a close of `validator`, or with `None` of the reference validator, starts, as far as the
/// journal goes: the watermark of its latest stored summary (settled or not), with the miners
/// that summary has lines for; with none, of the newest summary any validator stored; with none
/// at all, the journal's start (0) and no line. That close reads everything from there to its own
/// watermark, so this is where a [`CloseBudget`] counts from.
async fn close_start(
    conn: &mut AsyncPgConnection,
    validator: Option<Vec<u8>>,
) -> Result<Start, EpochError> {
    let named = match validator {
        Some(validator) => Some(validator),
        None => reference::table.select(reference::hotkey).first(conn).await.optional()?,
    };
    let mut latest = summaries::table.into_boxed();
    if let Some(named) = named {
        let theirs = summaries::table.filter(summaries::validator.eq(named.clone()));
        if diesel::select(diesel::dsl::exists(theirs)).get_result(conn).await? {
            latest = latest.filter(summaries::validator.eq(named));
        }
    }
    let found: Option<(i64, Vec<u8>)> = latest
        .order(summaries::epoch.desc())
        .select((summaries::epoch, summaries::bytes))
        .first(conn)
        .await
        .optional()?;
    let Some((epoch, bytes)) = found else {
        return Ok(Start { seq: 0, carried: BTreeSet::new() });
    };
    let to_seq = watermark(conn, epoch).await?.map(|mark| mark.to_seq);
    let seq = to_seq.ok_or(EpochError::Corrupt("a summary of an epoch with no watermark"))?;
    let summary = EpochSummary::parse(&bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    Ok(Start { seq, carried: summary.miners.iter().map(|line| line.hotkey).collect() })
}

/// How many non-empty work sets lie above `start`, counted up to `max`: one per watermark that
/// moved past the one before it, so one per distinct `to_seq` above `start` (a watermark still
/// waiting for its set counts too).
async fn open_sets(
    conn: &mut AsyncPgConnection,
    start: u64,
    max: usize,
) -> Result<usize, EpochError> {
    let ends: Vec<i64> = epoch_watermarks::table
        .filter(epoch_watermarks::to_seq.gt(signed(start, "watermark")?))
        .select(epoch_watermarks::to_seq)
        .distinct()
        .limit(i64::try_from(max).unwrap_or(i64::MAX))
        .load(conn)
        .await?;
    Ok(ends.len())
}

/// Takes the recorders' turn (an advisory lock held to the end of the transaction).
async fn recorders_turn(conn: &mut AsyncPgConnection) -> Result<(), EpochError> {
    bound_lock_waits(conn).await?;
    let turn = pg_advisory_xact_lock(RECORDERS_LOCK).is_null();
    let _: bool = diesel::select(turn).get_result(conn).await.map_err(busy)?;
    Ok(())
}

/// Records, in one transaction, a watermark for every epoch of `keys` (ascending) that has
/// none, each as far as the reference validator's next close can read within `budget`
/// ([`reach`], from [`close_start`]), and none past the one before it once `budget.sets`
/// non-empty sets lie above that start. One already recorded stands.
async fn mark(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    top: u64,
    now_ms: u64,
    budget: CloseBudget,
) -> Result<(), EpochError> {
    // One recorder at a time: each reads what the one before it committed, so a second control
    // finds the first one's watermarks and answers with them.
    recorders_turn(conn).await?;
    // The close after these boundaries reads from its start to the last of them: all of it
    // together is within one close's budget; the rest waits in the journal for the boundaries
    // after that close.
    let start = close_start(conn, None).await?;
    let mut open = open_sets(conn, start.seq, budget.sets).await?;
    // With every set the close may read taken, nothing is added: the journal is not read.
    let reach =
        if open < budget.sets { reach(conn, &start, top, budget).await? } else { start.seq };
    for key in keys {
        if watermark(conn, *key).await?.is_some() {
            continue;
        }
        let latest: Option<(i64, i64)> = epoch_watermarks::table
            .order(epoch_watermarks::epoch.desc())
            .select((epoch_watermarks::epoch, epoch_watermarks::to_seq))
            .first(conn)
            .await
            .optional()?;
        // Below an epoch that is recorded: its work is in that one's set.
        if latest.is_some_and(|(epoch, _)| epoch > *key) {
            return Err(EpochError::WatermarkOrder);
        }
        let from_seq = latest.map(|(_, to_seq)| units(to_seq)).transpose()?.unwrap_or(0);
        // Another recorder read a later top and got here first: this epoch adds nothing.
        let to_seq = if open < budget.sets { reach.max(from_seq) } else { from_seq };
        if to_seq > from_seq {
            open = open.saturating_add(1);
        }
        diesel::insert_into(epoch_watermarks::table)
            .values((
                epoch_watermarks::epoch.eq(*key),
                epoch_watermarks::to_seq.eq(signed(to_seq, "watermark")?),
                epoch_watermarks::recorded_ms.eq(signed(now_ms, "time")?),
            ))
            .execute(conn)
            .await
            .map_err(busy)?;
    }
    Ok(())
}

/// Whether `validator` may be (or stay) the reference validator: whether its next close, from
/// its latest stored summary ([`close_start`]) to the latest watermark, is within one close's
/// budget ([`CloseBudget::CLOSE`]). The boundary job keeps only the reference's next close within
/// it, so a reference whose close already lies beyond (one that fell behind, or one named on a
/// ledger whose watermarks were recorded before the budget) could never close, and every later
/// boundary would record an empty set. Takes the recorders' turn and `validator`'s write lock
/// (the one under which its summaries are stored), both held to the end of the caller's
/// transaction: run it in the transaction that names the reference, so no boundary is recorded
/// and no summary of `validator` stored between the answer and the naming (a first summary
/// stored then would give it its own start, the answer having counted from another's).
pub async fn reference_can_close(
    conn: &mut AsyncPgConnection,
    validator: &Hotkey,
) -> Result<bool, EpochError> {
    recorders_turn(conn).await?;
    lock_writes(conn, *validator).await?;
    let budget = CloseBudget::CLOSE;
    let start = close_start(conn, Some(validator.public_key().to_vec())).await?;
    let latest: Option<i64> = epoch_watermarks::table
        .select(diesel::dsl::max(epoch_watermarks::to_seq))
        .first(conn)
        .await?;
    let latest = latest.map(units).transpose()?.unwrap_or(0);
    if latest <= start.seq {
        return Ok(true);
    }
    if open_sets(conn, start.seq, budget.sets.saturating_add(1)).await? > budget.sets {
        return Ok(false);
    }
    Ok(reach(conn, &start, latest, budget).await? >= latest)
}

/// Builds and stores the work set of epoch `key`, which ends at its watermark `to_seq` and starts
/// at the watermark before it. Both are recorded and the settlements between them are committed
/// for good, so they are read and encoded with no lock held and outside any transaction; the
/// insert is one of its own. A set another builder stored first stands: whether this one stored
/// it is the answer.
async fn store_work(
    conn: &mut AsyncPgConnection,
    key: i64,
    to_seq: u64,
    now_ms: u64,
) -> Result<bool, EpochError> {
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
    let set = (
        epoch_work::epoch.eq(key),
        epoch_work::from_seq.eq(signed(from_seq, "watermark")?),
        epoch_work::to_seq.eq(signed(to_seq, "watermark")?),
        epoch_work::rows_count.eq(i64::try_from(work.len()).unwrap_or(i64::MAX)),
        epoch_work::sha256.eq(sha256(&blob).to_vec()),
        epoch_work::blob.eq(blob),
        epoch_work::built_ms.eq(signed(now_ms, "time")?),
    );
    conn.build_transaction()
        .read_committed()
        .run(async |conn| {
            bound_lock_waits(conn).await?;
            let stored = diesel::insert_into(epoch_work::table)
                .values(set)
                .on_conflict(epoch_work::epoch)
                .do_nothing()
                .execute(conn)
                .await
                .map_err(busy)?;
            debug_assert!(stored <= 1, "one work set per epoch");
            Ok(stored == 1)
        })
        .await
}

/// The epoch of the latest summary that was signed without a work set: the end of the history
/// a ledger was seeded with. No summary is stored for an epoch without its work set
/// ([`EpochError::WorkPending`]), so this never moves once work sets are recorded.
async fn seeded_history(conn: &mut AsyncPgConnection) -> Result<Option<i64>, EpochError> {
    let closed: Option<i64> = summaries::table
        .filter(summaries::epoch.ne_all(epoch_work::table.select(epoch_work::epoch)))
        .select(diesel::dsl::max(summaries::epoch))
        .first(conn)
        .await?;
    Ok(closed)
}

/// Records the watermark of the epoch `key` at the journal's top (or as far below it as one
/// work set reaches), with its work set, once: a second call (a retry, a second control)
/// answers with what is recorded. An epoch below one already recorded is refused
/// ([`EpochError::WatermarkOrder`]): its work is in that one's set.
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
/// first, then builds the work sets that wait (the oldest [`BACKLOG_MAX`], these among them),
/// and answers with each epoch's watermark as it stands, `work_recorded` once its set is
/// stored. One already recorded answers with what stands. `keys` ascend; more than
/// [`BACKLOG_MAX`] are refused before anything is written.
///
/// All are recorded from one reading of the journal's top, up to what the reference's next
/// close can read within [`CloseBudget::CLOSE`] (the module's step 2): the first takes the work
/// since the watermark before it up to that bound, the next what that left, and so on; those
/// after are empty, whatever settles meanwhile. What lies beyond stays above the last watermark
/// for the boundaries after that close.
pub async fn record_boundaries(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
) -> Result<Vec<Watermark>, EpochError> {
    record_boundaries_within(conn, keys, now_ms, CloseBudget::CLOSE).await
}

/// [`record_boundaries`], and how many work sets the call built for watermarks recorded before
/// it (not those of `keys`): those it stored itself, not one another builder stored first.
pub async fn record_boundaries_counting(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
) -> Result<(Vec<Watermark>, usize), EpochError> {
    record(conn, keys, now_ms, CloseBudget::CLOSE).await
}

/// [`record_boundaries`] within `budget` instead of [`CloseBudget::CLOSE`] (never beyond it:
/// each bound is clamped to the close's).
pub async fn record_boundaries_within(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
    budget: CloseBudget,
) -> Result<Vec<Watermark>, EpochError> {
    Ok(record(conn, keys, now_ms, budget).await?.0)
}

async fn record(
    conn: &mut AsyncPgConnection,
    keys: &[i64],
    now_ms: u64,
    budget: CloseBudget,
) -> Result<(Vec<Watermark>, usize), EpochError> {
    debug_assert!(budget == budget.within_close(), "a budget a close can read");
    if keys.len() > BACKLOG_MAX {
        return Err(EpochError::Backlog { missed: keys.len() });
    }
    if !keys.is_sorted_by(|a, b| a < b) {
        return Err(EpochError::WatermarkOrder);
    }
    let budget = budget.within_close();
    let top = committed_top(conn).await?;
    conn.build_transaction()
        .read_committed()
        .run(async |conn| mark(conn, keys, top, now_ms, budget).await)
        .await?;
    let (built, _) = build_waiting(conn, now_ms).await?;
    let mut recorded = Vec::with_capacity(keys.len());
    for key in keys {
        let stands = watermark(conn, *key).await?;
        recorded.push(stands.ok_or(EpochError::Corrupt("watermark vanished"))?);
    }
    let before = built.iter().filter(|key| !keys.contains(key)).count();
    Ok((recorded, before))
}

/// Builds work sets for the watermarks that have none and lie above the seeded history:
/// watermarks recorded before work sets were, which no close has covered yet, so the first
/// closes through the endpoint find their work, and watermarks whose own build did not finish.
/// Those at or below the last summary signed without a work set stay as they are, for ever:
/// their closes read the journal. That cutoff is any validator's, not the reference's, and no
/// summary stored later moves it: a summary is stored only for an epoch that has its work set.
///
/// One call builds the oldest [`BACKLOG_MAX`] and answers `(built, waiting)`: how many it built (a
/// set another builder stored first is not counted) and how many still wait. The job calls again,
/// pass after pass, until none waits. Recording a boundary does not wait for that: a new work set
/// starts at the watermark before it whether or not that one's set is built yet. Only a close whose
/// range reaches into watermarks still waiting is refused (its work sets do not tile yet) until the
/// passes are through.
pub async fn backfill_work(
    conn: &mut AsyncPgConnection,
    now_ms: u64,
) -> Result<(usize, usize), EpochError> {
    let (built, waiting) = build_waiting(conn, now_ms).await?;
    Ok((built.len(), waiting))
}

/// [`backfill_work`], answering the epochs whose work sets it stored.
async fn build_waiting(
    conn: &mut AsyncPgConnection,
    now_ms: u64,
) -> Result<(Vec<i64>, usize), EpochError> {
    let closed = seeded_history(conn).await?;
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
    let mut built = Vec::with_capacity(oldest.len());
    for (key, to_seq) in &oldest {
        if store_work(conn, *key, units(*to_seq)?, now_ms).await? {
            built.push(*key);
        }
    }
    let waiting = usize::try_from(all).unwrap_or(usize::MAX).saturating_sub(oldest.len());
    Ok((built, waiting))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sn46_types::epoch::{
        ConsensusMode, MinerLine, ModelLine, Pool, PoolInputs, Standing, Watermarks,
    };
    use sn46_types::ids::{Block, EpochId, Model, Netuid, Network, Uid};
    use sn46_types::units::{TokenCounts, Tokens, Units};

    /// Every number at its largest, in the longest spelling each field has.
    fn widest(lines: usize, models: &[Model]) -> EpochSummary {
        let top = Owed::new(Units::new(u64::MAX));
        let (prompt, completion) = (u64::MAX, u64::MAX);
        let counts = TokenCounts { prompt, cached: prompt, completion, reasoning: completion };
        let model = |model| ModelLine {
            model,
            rate: RateVersion::new(u32::MAX),
            requests: u64::MAX,
            tokens: Tokens::new(counts).unwrap(),
            owed: top,
        };
        let line = |n: usize| MinerLine {
            hotkey: Hotkey::from_public_key([u8::try_from(n % 256).unwrap(); 32]),
            uid: Uid::new(u16::MAX),
            standing: Standing::OwnerColdkey,
            balance_before: top,
            owed: top,
            claim: top,
            weight: u16::MAX,
            models: models.iter().copied().map(model).collect(),
        };
        let epoch = |n| {
            let block = Block::new(u64::MAX - n);
            EpochId::new(Network::Finney, Netuid::new(u16::MAX), block, block).unwrap()
        };
        EpochSummary {
            claim_epoch: epoch(1),
            pay_epoch: epoch(0),
            mode: ConsensusMode::Yuma,
            previous: [0xff; 32],
            watermarks: Watermarks::new(u64::MAX, u64::MAX).unwrap(),
            work: Some([0xff; 32]),
            pool: Pool::new(PoolInputs { alpha_rao: u64::MAX, units_per_alpha: u64::MAX }),
            burn_uid: Uid::new(u16::MAX),
            burn_weight: u16::MAX,
            top_ups: Vec::new(),
            miners: (0..lines).map(line).collect(),
        }
    }

    /// Codex pass 5: a range within every other bound gave a summary over 32 MiB.
    #[test]
    fn the_bound_on_a_summary_s_bytes_is_above_the_widest_summary_and_close_to_it() {
        for model in Model::ALL {
            for (lines, per) in [(0, 0), (1, 0), (1, 1), (2, 1), (3, 5)] {
                let bytes = widest(lines, &vec![model; per]).to_bytes().len();
                let bound = summary_bytes_bound(lines, lines * per);
                assert!(bytes <= bound, "{model:?}, {lines} lines of {per}: {bytes} > {bound}");
                assert!(bytes * 5 >= bound * 4, "{model:?}, {lines} lines of {per}: {bytes}");
            }
        }
        // The lines a settlement takes fit with room for model lines.
        let room = SUMMARY_BYTES_MAX - summary_bytes_bound(CloseBudget::CLOSE.lines, 0);
        assert!(room / SUMMARY_MODEL_LINE_BYTES > 100_000);
    }
}
