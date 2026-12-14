//! What control's boundary job writes (`sn46_epoch::boundary`), with a connection of the role
//! `sn46_feed` on a fresh database of the throwaway Postgres: a watermark and a work set per
//! boundary, every missed boundary on a return, a work set for a watermark that has none.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation, clippy::panic)]

mod common;

use common::{
    Ledger, MINER, NETUID, PRICE, Settled, TestDb, VALIDATOR, audit_like_the_auditor, chain, close,
    close_seeded, facts_of, next_epoch, payouts_of, posted_card,
};
use diesel_async::RunQueryDsl;
use sn46_epoch::boundary::{
    BACKLOG_MAX, CloseBudget, backfill_work, latest_boundary, record_boundaries,
    record_boundaries_within, record_boundary, reference_can_close, summary_bytes_bound,
};
use sn46_epoch::feed::wire::{CLOSE_READ_REQUESTS_MAX, CLOSE_SETS_MAX, work_requests};
use sn46_epoch::feed::{decode_work, work_hash};
use sn46_epoch::source::{EpochSource, StoredSummary, Watermark};
use sn46_epoch::{EpochError, key_of};
use sn46_types::epoch::{
    ConsensusMode, EpochSummary, MinerLine, Pool, PoolInputs, Standing, Watermarks,
};
use sn46_types::ids::{Block, EpochId, Hotkey, Model, Network, Uid};
use sn46_types::units::Owed;

const DEEPSEEK: Model = Model::DeepSeekV41Flash;
const NOW: u64 = 1_800_000_000_000;
const OTHER: Hotkey = Hotkey::from_public_key([3; 32]);

#[derive(diesel::QueryableByName, Debug, PartialEq, Eq)]
struct WorkSet {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    epoch: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    from_seq: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    to_seq: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    rows_count: i64,
    #[diesel(sql_type = diesel::sql_types::Bytea)]
    blob: Vec<u8>,
    #[diesel(sql_type = diesel::sql_types::Bytea)]
    sha256: Vec<u8>,
}

/// Every recorded work set, ascending by epoch, each checked against its own columns.
async fn work_sets(db: &TestDb) -> Vec<(i64, i64, i64, i64)> {
    let sets: Vec<WorkSet> = diesel::sql_query(
        "SELECT epoch, from_seq, to_seq, rows_count, blob, sha256 FROM validator.epoch_work \
         JOIN validator.epoch_watermarks USING (epoch, to_seq) ORDER BY epoch",
    )
    .load(&mut db.feed().await)
    .await
    .unwrap();
    for set in &sets {
        let work = decode_work(&set.blob).unwrap();
        assert_eq!(work.len() as i64, set.rows_count);
        assert_eq!(work_hash(&work).unwrap().to_vec(), set.sha256, "the hash a summary carries");
    }
    sets.iter().map(|s| (s.epoch, s.from_seq, s.to_seq, s.rows_count)).collect()
}

async fn settle(db: &TestDb, count: usize) {
    db.settle(&vec![Settled::new(DEEPSEEK, 1, 100, 100); count]).await;
}

/// A watermark at `to_seq` (where the one before it is) with its empty work set and nothing
/// else: a boundary recorded while older watermarks still wait for their sets.
async fn record_boundary_only(db: &TestDb, key: i64, to_seq: u64) -> Watermark {
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let blob = sn46_epoch::feed::encode_work(&[]).unwrap();
    let hash = sn46_hop::crypto::sha256(&blob);
    db.sql(&format!("INSERT INTO validator.epoch_watermarks VALUES ({key}, {to_seq}, 0)"))
        .await
        .unwrap();
    db.sql(&format!(
        "INSERT INTO validator.epoch_work (epoch, from_seq, to_seq, rows_count, blob, sha256, \
         built_ms) VALUES ({key}, {to_seq}, {to_seq}, 0, '\\x{}', '\\x{}', 0)",
        hex(&blob),
        hex(&hash)
    ))
    .await
    .unwrap();
    recorded(to_seq)
}

/// A close's budget with work sets of `max` miner settlements (the job's are of 4,000,000).
const fn rows(max: usize) -> CloseBudget {
    CloseBudget { rows: max, ..CloseBudget::CLOSE }
}

fn recorded(to_seq: u64) -> Watermark {
    Watermark { to_seq, work_recorded: true }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_watermark_is_recorded_for_each_missed_boundary() {
    let Some(db) = TestDb::new("a_late_watermark_is_recorded").await else { return };
    let mut feed = db.feed().await;
    // A cold start: no watermark yet, so only the boundary that just passed is recorded, and it
    // takes all the work so far.
    settle(&db, 2).await;
    assert_eq!(latest_boundary(&mut feed).await, Ok(None));
    assert_eq!(record_boundaries(&mut feed, &[40], NOW).await, Ok(vec![recorded(2)]));
    assert_eq!(latest_boundary(&mut feed).await, Ok(Some(40)));
    // One boundary missed (80), and back at the next (120): the first carries the backlog.
    settle(&db, 3).await;
    let back = record_boundaries(&mut feed, &[80, 120], NOW + 1).await;
    assert_eq!(back, Ok(vec![recorded(5), recorded(5)]));
    // Two missed (160, 200) with work landing all along, back at 240.
    settle(&db, 1).await;
    let back = record_boundaries(&mut feed, &[160, 200, 240], NOW + 2).await;
    assert_eq!(back, Ok(vec![recorded(6); 3]));
    // On time again.
    settle(&db, 1).await;
    assert_eq!(record_boundary(&mut feed, 280, NOW + 3).await, Ok(recorded(7)));
    let sets = work_sets(&db).await;
    let expected = [
        (40, 0, 2, 2),
        (80, 2, 5, 3),
        (120, 5, 5, 0),
        (160, 5, 6, 1),
        (200, 6, 6, 0),
        (240, 6, 6, 0),
        (280, 6, 7, 1),
    ];
    assert_eq!(sets, expected);
    // Each is recorded once: a retry, or a second control, changes nothing and is told so.
    settle(&db, 1).await;
    let again = record_boundaries(&mut feed, &[160, 200, 240, 280], NOW + 9).await;
    assert_eq!(again, Ok(vec![recorded(6), recorded(6), recorded(6), recorded(7)]));
    assert_eq!(work_sets(&db).await, expected);
    // A boundary remembered after a later one was recorded is refused: its work is in that one.
    assert_eq!(record_boundary(&mut feed, 100, NOW).await, Err(EpochError::WatermarkOrder));
    assert_eq!(
        record_boundaries(&mut feed, &[360, 320], NOW).await,
        Err(EpochError::WatermarkOrder)
    );
    // A return after too long an outage is refused whole, by name.
    let missed = BACKLOG_MAX + 1;
    let keys: Vec<i64> = (0..missed as i64).map(|n| 320 + 40 * n).collect();
    let refused = record_boundaries(&mut feed, &keys, NOW).await;
    assert_eq!(refused, Err(EpochError::Backlog { missed }));
    assert_eq!(latest_boundary(&mut feed).await, Ok(Some(280)), "nothing was written");
    db.finish().await;
}

/// A validator's summary of epoch `key` as the ledger holds it, continuing `previous` (its own
/// summary of that epoch): only where it ends matters to the boundary job.
async fn summary_row(db: &TestDb, validator: Hotkey, key: i64, previous: Option<i64>) {
    summary_with_lines(db, validator, key, previous, &[]).await;
}

/// Canonical summary bytes with a line for each of `miners`: who has a line is all the boundary
/// job reads of a summary (each may carry a balance into the next close).
fn summary_bytes(miners: &[Hotkey]) -> Vec<u8> {
    let epoch = |start, end| EpochId::new(Network::Local, NETUID, start, end).unwrap();
    let line = |(uid, hotkey): (usize, &Hotkey)| MinerLine {
        hotkey: *hotkey,
        uid: Uid::new(u16::try_from(uid).unwrap()),
        standing: Standing::Payable,
        balance_before: Owed::ZERO,
        owed: Owed::ZERO,
        claim: Owed::ZERO,
        weight: 0,
        models: Vec::new(),
    };
    EpochSummary {
        claim_epoch: epoch(Block::new(1), Block::new(40)),
        pay_epoch: epoch(Block::new(41), Block::new(80)),
        mode: ConsensusMode::Null,
        previous: [0; 32],
        watermarks: Watermarks::new(0, 0).unwrap(),
        work: None,
        pool: Pool::new(PoolInputs { alpha_rao: 0, units_per_alpha: 0 }),
        burn_uid: Uid::new(0),
        burn_weight: 0,
        top_ups: Vec::new(),
        miners: miners.iter().enumerate().map(line).collect(),
    }
    .to_bytes()
}

/// [`summary_row`] with a line for each of `miners`.
async fn summary_with_lines(
    db: &TestDb,
    validator: Hotkey,
    key: i64,
    previous: Option<i64>,
    miners: &[Hotkey],
) {
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let me = format!("'\\x{}'", hex(validator.public_key()));
    let hash = |key: i64| format!("'\\x{}'", hex(&[u8::try_from(key % 251).unwrap(); 32]));
    let (previous, previous_validator, previous_epoch) = match previous {
        Some(earlier) => (hash(earlier), me.clone(), earlier.to_string()),
        None => ("NULL".into(), "NULL".into(), "NULL".into()),
    };
    db.sql(&format!(
        "INSERT INTO validator.summaries VALUES ({me}, {key}, {}, {previous}, '\\x{}', \
         '\\x00', {previous_validator}, {previous_epoch})",
        hash(key),
        hex(&summary_bytes(miners))
    ))
    .await
    .unwrap();
}

/// A backlog larger than one work set is never handed to one close: no watermark goes beyond
/// the work set's worth of miner settlements above where the next close starts (the reference
/// validator's latest summary, else the newest summary of any validator, else the journal's
/// start), so a close reads at most one set, and the rest drains one set per close.
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_larger_than_a_work_set_is_worked_off_a_set_a_close() {
    let Some(db) = TestDb::new("a_backlog_larger_than_a_work_set").await else { return };
    let (mut feed, source) = (db.feed().await, db.source(VALIDATOR));
    // Ten settlements over three boundaries, four to a work set, nothing closed yet: the first
    // close starts at the journal's start and reads the first four.
    settle(&db, 10).await;
    let back = record_boundaries_within(&mut feed, &[40, 80, 120], NOW, rows(4)).await;
    assert_eq!(back, Ok(vec![recorded(4), recorded(4), recorded(4)]));
    // Another validator closed epoch 120 (no reference named): the next close starts there.
    summary_row(&db, OTHER, 120, None).await;
    settle(&db, 11).await;
    let back = record_boundaries_within(&mut feed, &[160, 200], NOW, rows(4)).await;
    assert_eq!(back, Ok(vec![recorded(8), recorded(8)]));
    // The reference, ours, closed epoch 40 only: closes start from it, behind the other's, so
    // no boundary takes more until it closes again.
    summary_row(&db, VALIDATOR, 40, None).await;
    db.set_reference(VALIDATOR).await;
    summary_row(&db, OTHER, 200, Some(120)).await;
    assert_eq!(
        record_boundaries_within(&mut feed, &[240], NOW, rows(4)).await,
        Ok(vec![recorded(8)])
    );
    // Its close of 240 reads (4, 8]; then the next boundary takes the next four.
    summary_row(&db, VALIDATOR, 240, Some(40)).await;
    assert_eq!(
        record_boundaries_within(&mut feed, &[280], NOW, rows(4)).await,
        Ok(vec![recorded(12)])
    );
    summary_row(&db, VALIDATOR, 280, Some(240)).await;
    let rest = record_boundaries_within(&mut feed, &[320, 360, 400], NOW, rows(4)).await;
    assert_eq!(rest, Ok(vec![recorded(16), recorded(16), recorded(16)]));
    summary_row(&db, VALIDATOR, 400, Some(280)).await;
    let last = record_boundaries_within(&mut feed, &[440, 480], NOW, rows(4)).await;
    assert_eq!(last, Ok(vec![recorded(20), recorded(20)]));
    summary_row(&db, VALIDATOR, 480, Some(400)).await;
    assert_eq!(
        record_boundaries_within(&mut feed, &[520], NOW, rows(4)).await,
        Ok(vec![recorded(21)])
    );
    let expected = [
        (40, 0, 4, 4),
        (80, 4, 4, 0),
        (120, 4, 4, 0),
        (160, 4, 8, 4),
        (200, 8, 8, 0),
        (240, 8, 8, 0),
        (280, 8, 12, 4),
        (320, 12, 16, 4),
        (360, 16, 16, 0),
        (400, 16, 16, 0),
        (440, 16, 20, 4),
        (480, 20, 20, 0),
        (520, 20, 21, 1),
    ];
    assert_eq!(work_sets(&db).await, expected);
    // Every settlement is in one set, and each close of the reference read at most four.
    for (from_seq, to_seq) in [(0, 4), (4, 8), (8, 12), (12, 16), (16, 20), (20, 21)] {
        assert!(source.work(from_seq, to_seq).await.unwrap().len() <= 4);
    }
    assert_eq!(source.work(0, 21).await.unwrap().len(), 21);
    db.finish().await;
}

/// A stalled reference signer with a settlement at every boundary: once `CLOSE_SETS_MAX`
/// non-empty work sets lie above its latest summary, the boundaries record empty sets and the
/// settlements wait in the journal, so its next close reads within the endpoint's request
/// budget, and the boundary after that close takes what waited, in one set.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_reference_never_faces_more_work_sets_than_one_close_reads() {
    let Some(db) = TestDb::new("a_stalled_reference").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.set_reference(VALIDATOR).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    let mut feed = db.feed().await;
    let settled = async |closed| {
        let (summary, stored) = close(&source, &fake, closed).await;
        let rows = payouts_of(&summary, 0, Some(0));
        source.store_payouts(stored.key, &stored.hash, &rows).await.unwrap();
    };
    // The reference closes once and settles it, then its signer stops.
    settle(&db, 1).await;
    let first = next_epoch(&fake).await;
    record_boundary(&mut feed, key_of(&first).unwrap(), NOW).await.unwrap();
    settled(first).await;
    // One settlement a boundary, over two boundaries more than one close reads sets for.
    let mut last = first;
    for _ in 0..CLOSE_SETS_MAX + 2 {
        settle(&db, 1).await;
        last = next_epoch(&fake).await;
        record_boundary(&mut feed, key_of(&last).unwrap(), NOW).await.unwrap();
    }
    let mark = source.watermark_at(key_of(&last).unwrap()).await.unwrap().unwrap();
    assert_eq!(mark, recorded(1 + CLOSE_SETS_MAX as u64), "the last two wait in the journal");
    // What the endpoint lists for the close is every set it reads, in fewer requests than one
    // close may make, and the close goes through.
    let listed = source.work_sets(1, mark.to_seq).await.unwrap();
    assert_eq!(listed.len(), CLOSE_SETS_MAX);
    assert_eq!(work_requests(&listed), CLOSE_SETS_MAX + 1);
    assert!(work_requests(&listed) <= CLOSE_READ_REQUESTS_MAX);
    let facts = facts_of(&source, &fake, last, PRICE).await.unwrap();
    assert_eq!(facts.work.len(), CLOSE_SETS_MAX);
    settled(last).await;
    // The next boundary takes the two that waited and its own; the close after reads them.
    settle(&db, 1).await;
    let next = next_epoch(&fake).await;
    let mark = record_boundary(&mut feed, key_of(&next).unwrap(), NOW).await;
    assert_eq!(mark, Ok(recorded(CLOSE_SETS_MAX as u64 + 4)));
    let set = *work_sets(&db).await.last().unwrap();
    assert_eq!((set.1, set.2, set.3), (CLOSE_SETS_MAX as i64 + 1, CLOSE_SETS_MAX as i64 + 4, 3));
    assert_eq!(facts_of(&source, &fake, next, PRICE).await.unwrap().work.len(), 3);
    settled(next).await;
    db.finish().await;
}

/// Codex pass 4: a miner owed under more rate versions than a summary has model lines for (64)
/// made the reference's close fail for good, and with it every boundary after. A watermark
/// stops before the settlement that would give a miner its 65th line; one that owes nothing
/// adds no line, but cites its card, and the cards cited are bounded too.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_never_gives_a_miner_more_model_lines_than_a_summary_carries() {
    let Some(db) = TestDb::new("a_close_never_gives_a_miner").await else { return };
    let lines = sn46_payout::MODEL_LINES_MAX as u32;
    for version in 1..=lines + 2 {
        db.load_card(version, &posted_card(version, DEEPSEEK, 1)).await;
    }
    db.set_reference(VALIDATOR).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    let mut feed = db.feed().await;
    // One settlement under each version, the 65th owing nothing, the 66th owing.
    let owing = |version: u32| Settled::new(DEEPSEEK, version, 100, 100);
    let mut work: Vec<Settled> = (1..=lines).map(owing).collect();
    work.push(Settled::new(DEEPSEEK, lines + 1, 100, 0));
    work.push(owing(lines + 2));
    db.settle(&work).await;
    let first = next_epoch(&fake).await;
    let mark = record_boundary(&mut feed, key_of(&first).unwrap(), NOW).await;
    assert_eq!(mark, Ok(recorded(u64::from(lines) + 1)), "the 66th would be a 65th line");
    let (summary, stored) = close(&source, &fake, first).await;
    assert_eq!(summary.miners[0].models.len(), lines as usize);
    source
        .store_payouts(stored.key, &stored.hash, &payouts_of(&summary, 0, Some(0)))
        .await
        .unwrap();
    let next = next_epoch(&fake).await;
    let mark = record_boundary(&mut feed, key_of(&next).unwrap(), NOW).await;
    assert_eq!(mark, Ok(recorded(u64::from(lines) + 2)));
    let (summary, _) = close(&source, &fake, next).await;
    assert_eq!(summary.miners[0].models.len(), 1);
    // The cards: with three to a close, a fourth version waits, owing or not.
    let budget = CloseBudget { cards: 3, ..CloseBudget::CLOSE };
    db.settle(&[owing(1), Settled::new(DEEPSEEK, 2, 100, 0), owing(2), owing(3), owing(4)]).await;
    let later = [key_of(&next).unwrap() + 1];
    let marks = record_boundaries_within(&mut feed, &later, NOW, budget).await;
    assert_eq!(marks, Ok(vec![recorded(u64::from(lines) + 6)]));
    db.finish().await;
}

/// Codex pass 4: naming a validator whose next close already lies beyond one close's budget
/// froze every validator's watermarks: the boundaries keep only the reference's close within
/// it, so it could never close, and they recorded empty sets from then on. Such a validator is
/// not the reference until it can close; the one that keeps up can always be named.
#[tokio::test(flavor = "multi_thread")]
async fn a_validator_whose_close_lies_beyond_the_budget_is_not_named_the_reference() {
    let Some(db) = TestDb::new("a_validator_beyond_the_budget").await else { return };
    db.set_reference(VALIDATOR).await;
    let mut feed = db.feed().await;
    let can_close = async |validator: Hotkey| {
        let mut conn = db.feed().await;
        conn.build_transaction()
            .read_committed()
            .run(async |conn| reference_can_close(conn, &validator).await)
            .await
    };
    // Both close the first boundary; then the other stops and ours closes every boundary.
    settle(&db, 1).await;
    record_boundaries(&mut feed, &[40], NOW).await.unwrap();
    summary_row(&db, VALIDATOR, 40, None).await;
    summary_row(&db, OTHER, 40, None).await;
    let mut previous = 40;
    for n in 2..=CLOSE_SETS_MAX as i64 {
        settle(&db, 1).await;
        record_boundaries(&mut feed, &[n * 40], NOW).await.unwrap();
        summary_row(&db, VALIDATOR, n * 40, Some(previous)).await;
        previous = n * 40;
    }
    // The other's close spans 63 sets: it may still be named.
    assert_eq!(can_close(OTHER).await, Ok(true));
    settle(&db, 1).await;
    record_boundaries(&mut feed, &[(CLOSE_SETS_MAX as i64 + 1) * 40], NOW).await.unwrap();
    assert_eq!(can_close(OTHER).await, Ok(true), "64 sets, one close's");
    settle(&db, 1).await;
    record_boundaries(&mut feed, &[(CLOSE_SETS_MAX as i64 + 2) * 40], NOW).await.unwrap();
    assert_eq!(can_close(OTHER).await, Ok(false), "65 sets");
    assert_eq!(can_close(VALIDATOR).await, Ok(true));
    db.finish().await;
}

/// Codex pass 5: a range within the settlements, sets, model lines and cards could still give a
/// summary its settlement refuses (more lines than the 4,096 credits a settlement takes) or one
/// over 32 MiB. A watermark stops before the settlement that would add the line or the bytes one
/// too many; the start summary's lines count, as each may carry a balance in, and a settlement
/// that owes nothing adds neither.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_never_holds_more_summary_lines_or_bytes_than_it_may() {
    let Some(db) = TestDb::new("a_close_never_holds_more_lines").await else { return };
    assert_eq!(CloseBudget::CLOSE.lines, 4_096, "the credits a settlement takes");
    db.set_reference(VALIDATOR).await;
    let mut feed = db.feed().await;
    let (one, two) = (Hotkey::from_public_key([21; 32]), Hotkey::from_public_key([22; 32]));
    let by = |miner, version, owed| Settled { miner, ..Settled::new(DEEPSEEK, version, 100, owed) };
    record_boundaries(&mut feed, &[40], NOW).await.unwrap();
    summary_with_lines(&db, VALIDATOR, 40, None, &[MINER]).await;
    // Two lines to a summary: the start's (the miner's) and one more.
    db.settle(&[by(MINER, 1, 100), by(one, 1, 0), by(one, 1, 100), by(two, 1, 100)]).await;
    let lines = CloseBudget { lines: 2, ..CloseBudget::CLOSE };
    let marks = record_boundaries_within(&mut feed, &[80], NOW, lines).await;
    assert_eq!(marks, Ok(vec![recorded(3)]), "the second miner would be a third line");
    // The bytes of three lines and one model line: the second miner's settlement fits, the
    // miner's next one, a model line more, does not.
    summary_with_lines(&db, VALIDATOR, 80, Some(40), &[MINER, one]).await;
    db.settle(&[by(MINER, 1, 100)]).await;
    let bytes = CloseBudget { bytes: summary_bytes_bound(3, 1), ..CloseBudget::CLOSE };
    let marks = record_boundaries_within(&mut feed, &[120], NOW, bytes).await;
    assert_eq!(marks, Ok(vec![recorded(4)]));
    db.finish().await;
}

/// Codex pass 5: a first summary of the validator to be named, stored between the check and the
/// naming, gave it a start the check had not counted from (with none, it counted from another
/// validator's latest). The check holds that validator's write lock to the naming's commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_validator_stores_no_summary_while_it_is_being_named() {
    let Some(db) = TestDb::new("a_validator_stores_no_summary").await else { return };
    db.set_reference(VALIDATOR).await;
    let named = [b"sn46/validator-writes/".as_slice(), OTHER.public_key()].concat();
    let digest = sn46_hop::crypto::sha256(&named);
    let key = i64::from_be_bytes(*digest.first_chunk::<8>().unwrap());
    #[derive(diesel::QueryableByName)]
    struct Got {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        got: bool,
    }
    let try_lock = format!("SELECT pg_try_advisory_xact_lock({key}) AS got");
    let mut other = db.feed().await;
    let free: Got = diesel::sql_query(&try_lock).get_result(&mut other).await.unwrap();
    assert!(free.got, "nobody holds it before");
    let mut naming = db.feed().await;
    let held = naming
        .build_transaction()
        .read_committed()
        .run(async |conn| {
            assert_eq!(reference_can_close(conn, &OTHER).await, Ok(true));
            let got: Got = diesel::sql_query(&try_lock).get_result(&mut other).await?;
            Ok::<_, diesel::result::Error>(!got.got)
        })
        .await;
    assert!(held.unwrap(), "held to the naming's commit");
    db.finish().await;
}

/// Routers settle while a boundary is recorded: the epoch lock is held for the reading of the
/// journal's top, not while watermarks and work sets wait their turn or are built.
#[tokio::test(flavor = "multi_thread")]
async fn settlements_go_on_while_a_boundary_is_recorded() {
    use diesel_async::AsyncConnection;
    use std::time::{Duration, Instant};
    let Some(db) = TestDb::new("settlements_go_on_while").await else { return };
    settle(&db, 3).await;
    // The recording stalls after it read the top: the work sets are locked away from it.
    let mut stall = diesel_async::AsyncPgConnection::establish(&db.url).await.unwrap();
    diesel::sql_query("BEGIN").execute(&mut stall).await.unwrap();
    diesel::sql_query("LOCK TABLE validator.epoch_work IN ACCESS EXCLUSIVE MODE")
        .execute(&mut stall)
        .await
        .unwrap();
    let mut feed = db.feed().await;
    let recording = tokio::spawn(async move { record_boundary(&mut feed, 40, NOW).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!recording.is_finished());
    let asked = Instant::now();
    settle(&db, 2).await;
    assert!(asked.elapsed() < Duration::from_secs(5), "{:?}", asked.elapsed());
    diesel::sql_query("COMMIT").execute(&mut stall).await.unwrap();
    // What settled while it was recorded is above the watermark: the next boundary's.
    assert_eq!(recording.await.unwrap(), Ok(recorded(3)));
    assert_eq!(work_sets(&db).await, [(40, 0, 3, 3)]);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_settlement_sequence_is_contiguous_with_no_row_claimed_twice() {
    let Some(db) = TestDb::new("the_settlement_sequence").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    // A session whose transactions are REPEATABLE READ unless they say otherwise: the ledger
    // refuses a watermark or a work set written on a snapshot older than another writer's
    // commit, and the boundary's transactions each say READ COMMITTED.
    let repeatable = async || {
        let mut feed = db.feed().await;
        diesel::sql_query("SET default_transaction_isolation = 'repeatable read'")
            .execute(&mut feed)
            .await
            .unwrap();
        feed
    };
    let mut feed = repeatable().await;
    // Boundaries on time, missed and empty, with settlements landing while a boundary is
    // recorded: two recorders race for each, as two controls would.
    let mut claims = Vec::new();
    for (settled, missed) in [(3, 0), (0, 0), (4, 2), (1, 1), (2, 0)] {
        settle(&db, settled).await;
        let mut keys = Vec::new();
        for _ in 0..=missed {
            claims.push(next_epoch(&fake).await);
            keys.push(key_of(claims.last().unwrap()).unwrap());
        }
        let mut other = repeatable().await;
        let (ours, theirs, ()) = tokio::join!(
            record_boundaries(&mut feed, &keys, NOW),
            record_boundaries(&mut other, &keys, NOW),
            async {
                for _ in 0..12 {
                    settle(&db, 1).await;
                }
            },
        );
        assert_eq!(ours, theirs, "one watermark per epoch, whoever recorded it");
        let recorded = ours.unwrap();
        // One position for the missed boundaries and the one that just passed: what settled
        // while they were recorded is in the first of them or in none.
        assert!(recorded.iter().all(|mark| mark.to_seq == recorded[0].to_seq), "{recorded:?}");
    }
    settle(&db, 2).await; // not in any epoch yet
    let sets = work_sets(&db).await;
    assert_eq!(sets.len(), claims.len());
    // The work sets tile the journal from its start: each begins where the one before ended.
    let mut covered = 0;
    for (_, from_seq, to_seq, rows) in &sets {
        assert_eq!(*from_seq, covered);
        assert_eq!(*rows, to_seq - from_seq, "every settlement here is a miner's");
        covered = *to_seq;
    }
    // Every settlement up to the last watermark is in exactly one work set.
    #[derive(diesel::QueryableByName)]
    struct Claimed {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        times: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        settlements: i64,
    }
    let claimed = "SELECT count(*) AS times, count(DISTINCT s.ledger_seq) AS settlements \
                   FROM ledger.settlements s JOIN validator.epoch_work k \
                   ON s.ledger_seq > k.from_seq AND s.ledger_seq <= k.to_seq";
    let counts: Vec<Claimed> = diesel::sql_query(claimed).load(&mut feed).await.unwrap();
    assert_eq!((counts[0].times, counts[0].settlements), (covered, covered));
    assert!((10..=70).contains(&covered), "the racing settlements fell on one side or the other");
    // And the closes over them, one per epoch, claim each request once.
    let mut requests = 0;
    for claim in claims {
        let (summary, stored) = close(&source, &fake, claim).await;
        requests += summary.miners.iter().map(|m| m.models[0].requests).sum::<u64>();
        audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
        let rows = payouts_of(&summary, 0, Some(0));
        source.store_payouts(stored.key, &stored.hash, &rows).await.unwrap();
    }
    assert_eq!(requests as i64, covered);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watermark_above_the_reference_summary_gets_its_work_set() {
    let Some(db) = TestDb::new("a_watermark_above").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.set_reference(VALIDATOR).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    let mut feed = db.feed().await;
    // The ledger as seeded: two legacy closes of the reference validator, settled, and above
    // them two watermarks the signer of before recorded and never closed over.
    let mut seeded = Vec::new();
    for _ in 0..2 {
        settle(&db, 1).await;
        let closed = next_epoch(&fake).await;
        db.record_legacy_watermark(key_of(&closed).unwrap()).await.unwrap();
        let (summary, stored) = close_seeded(&db, &fake, closed).await;
        let rows = payouts_of(&summary, 0, None);
        source.store_payouts(stored.key, &stored.hash, &rows).await.unwrap();
        seeded.push(stored);
    }
    let stored = seeded[1].clone();
    let mut open = Vec::new();
    for count in [3, 0] {
        settle(&db, count).await;
        open.push(next_epoch(&fake).await);
        db.record_legacy_watermark(key_of(&open[open.len() - 1]).unwrap()).await.unwrap();
    }
    let (first, second) = (key_of(&open[0]).unwrap(), key_of(&open[1]).unwrap());
    assert_eq!(work_sets(&db).await, []);
    assert_eq!(backfill_work(&mut feed, NOW).await, Ok((2, 0)));
    // The closed epoch keeps none (its close reads the journal); the open ones tile on from it.
    assert_eq!(work_sets(&db).await, [(first, 2, 5, 3), (second, 5, 5, 0)]);
    assert_eq!(backfill_work(&mut feed, NOW).await, Ok((0, 0)), "once");
    assert!(source.watermark_at(first).await.unwrap().unwrap().work_recorded);
    assert!(!source.watermark_at(stored.key).await.unwrap().unwrap().work_recorded);
    // The first close through the endpoint finds its work, and carries its hash.
    let facts = facts_of(&source, &fake, open[0], PRICE).await.unwrap();
    assert_eq!((facts.work.len(), facts.work_hash.is_some()), (3, true));
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
    // Naming another reference validator, one whose only summary is of the first epoch, moves
    // nothing: the second epoch's summary was signed without a work hash by somebody, and no
    // work set appears under it.
    db.seed_summary(OTHER, &seeded[0]).await;
    db.set_reference(OTHER).await;
    assert_eq!(backfill_work(&mut feed, NOW).await, Ok((0, 0)));
    assert!(!source.watermark_at(stored.key).await.unwrap().unwrap().work_recorded);
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
    // More bare watermarks than one pass builds: the oldest are built, the rest wait for the
    // next pass, and a boundary is recorded meanwhile.
    for (missing, passes) in
        [(65, vec![(64, 1), (1, 0)]), (200, vec![(64, 136), (64, 72), (64, 8), (8, 0)])]
    {
        let top = latest_boundary(&mut feed).await.unwrap().unwrap();
        let mut bare = String::from("INSERT INTO validator.epoch_watermarks VALUES ");
        for n in 1..=missing {
            bare.push_str(&format!("({}, 5, 0),", top + n));
        }
        db.sql(bare.trim_end_matches(',')).await.unwrap();
        let before = work_sets(&db).await.len();
        assert_eq!(backfill_work(&mut feed, NOW).await, Ok(passes[0]));
        // A boundary is recorded meanwhile, its own set with it and none of those that wait.
        let next = top + missing + 1;
        assert_eq!(record_boundary_only(&db, next, 5).await, recorded(5));
        // A validator's summary of that boundary lands before the next pass (stored as the
        // endpoint would, whatever it was built on): the watermarks below it still get theirs.
        let hasty = Hotkey::from_public_key([missing as u8; 32]);
        db.seed_summary(hasty, &StoredSummary { key: next, ..seeded[0].clone() }).await;
        for pass in &passes[1..] {
            assert_eq!(backfill_work(&mut feed, NOW).await, Ok(*pass));
        }
        assert_eq!(backfill_work(&mut feed, NOW).await, Ok((0, 0)));
        let sets = work_sets(&db).await;
        assert_eq!(sets.len(), before + missing as usize + 1);
        assert!(sets[before..].iter().all(|set| (set.1, set.2, set.3) == (5, 5, 0)));
    }
    // The first close through the endpoint reads across all of them.
    let facts = facts_of(&source, &fake, open[0], PRICE).await.unwrap();
    assert_eq!(facts.work.len(), 3);
    db.finish().await;
}
