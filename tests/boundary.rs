//! What control's boundary job writes (`sn46_epoch::boundary`), with a connection of the role
//! `sn46_feed` on a fresh database of the throwaway Postgres: a watermark and a work set per
//! boundary, every missed boundary on a return, a work set for a watermark that has none.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation, clippy::panic)]

mod common;

use common::{
    Ledger, PRICE, Settled, TestDb, VALIDATOR, audit_like_the_auditor, chain, close, facts_of,
    next_epoch, payouts_of, posted_card,
};
use diesel_async::RunQueryDsl;
use sn46_epoch::boundary::{
    BACKLOG_MAX, backfill_work, latest_boundary, record_boundaries, record_boundary,
};
use sn46_epoch::feed::{decode_work, work_hash};
use sn46_epoch::source::{EpochSource, Watermark};
use sn46_epoch::{EpochError, key_of};
use sn46_types::ids::Model;

const DEEPSEEK: Model = Model::DeepSeekV41Flash;
const NOW: u64 = 1_800_000_000_000;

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

#[tokio::test(flavor = "multi_thread")]
async fn the_settlement_sequence_is_contiguous_with_no_row_claimed_twice() {
    let Some(db) = TestDb::new("the_settlement_sequence").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    let mut feed = db.feed().await;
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
        let mut other = db.feed().await;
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
    // The ledger as seeded: a legacy close of the reference validator, settled, and above it
    // two watermarks the signer of before recorded and never closed over.
    settle(&db, 2).await;
    let closed = next_epoch(&fake).await;
    db.record_legacy_watermark(key_of(&closed).unwrap()).await.unwrap();
    let (summary, stored) = close(&source, &fake, closed).await;
    source.store_payouts(stored.key, &stored.hash, &payouts_of(&summary, 0, None)).await.unwrap();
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
        assert_eq!(record_boundary(&mut feed, top + missing + 1, NOW).await, Ok(recorded(5)));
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
