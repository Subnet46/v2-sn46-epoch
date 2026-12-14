//! A close reads the rate cards its work cites and no others (issue 01: reading "every card" read
//! the oldest 4,096, so once the price check had loaded more, the newest were dropped without an
//! error and every close of new work failed). Against Postgres.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation)]

mod common;

use common::{PRICE, Settled, TestDb, chain, close, facts_of, next_epoch, posted_card};
use sn46_epoch::EpochError;
use sn46_epoch::inputs::owed_mismatch;
use sn46_epoch::store::PayoutRow;
use sn46_epoch::view::PoolPrice;
use sn46_payout::summary::{audit, build_summary};
use sn46_types::epoch::EpochSummary;
use sn46_types::ids::Model;
use sn46_types::units::{Owed, Units};

const DEEPSEEK: Model = Model::DeepSeekV41Flash;
const GLM: Model = Model::Glm53Flash;

/// What the auditor does with a stored summary: the facts again from the ledger at the summary's
/// own price, every settlement's owed recomputed from its card, the payout audit, and the rebuild
/// compared byte for byte.
async fn audit_like_the_auditor(db: &TestDb, fake: &sn46_chain::fake::FakeChain, bytes: &[u8]) {
    let summary = EpochSummary::parse(bytes).unwrap();
    let price = PoolPrice::UnitsPerAlpha(summary.pool.units_per_alpha());
    let facts = facts_of(db, fake, summary.claim_epoch, price).await.unwrap();
    assert_eq!(owed_mismatch(&facts.work, &facts.rates), None);
    audit(&summary, &facts.context()).unwrap();
    let rebuilt = build_summary(&facts.context(), facts.miners.clone()).unwrap();
    assert_eq!(rebuilt.summary.to_bytes(), bytes, "the ledger gives the same summary again");
}

/// Asked before any connection is taken, so it needs no database.
#[tokio::test]
async fn more_cited_versions_than_a_close_may_cite_are_refused_by_name() {
    use sn46_epoch::store::{RATE_CARDS_CITED_MAX, Store};
    use sn46_types::ids::RateVersion;
    let store = Store::connect("postgres://nobody@127.0.0.1:1/none", 1).unwrap();
    let cited = RATE_CARDS_CITED_MAX + 1;
    let versions: Vec<RateVersion> = (1..=cited as u32).map(RateVersion::new).collect();
    let refused = store.rate_cards_cited(&versions).await;
    assert_eq!(refused, Err(EpochError::TooManyCards { cited }));
    assert_eq!(store.rate_cards_cited(&[]).await, Ok(Vec::new()), "nothing cited, nothing read");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_5000th_card_still_closes() {
    let Some(db) = TestDb::new("the_5000th_card_still_closes").await else { return };
    // 4,999 cards paying one unit a prompt token, then the newest paying two.
    let template = posted_card(1, DEEPSEEK, 1).replace('\'', "''");
    db.sql(&format!(
        "INSERT INTO ledger.rate_cards SELECT v, convert_to(replace('{template}', \
         'version = 1', 'version = ' || v), 'UTF8'), 0 FROM generate_series(1, 4999) v"
    ))
    .await
    .unwrap();
    db.load_card(5_000, &posted_card(5_000, DEEPSEEK, 2)).await;
    let fake = chain();
    // Work under the newest card and under an old one, in one epoch.
    let work = [Settled::new(DEEPSEEK, 5_000, 1_000, 2_000), Settled::new(DEEPSEEK, 2, 500, 500)];
    db.settle(1, &work).await;
    let claim = next_epoch(&fake).await;
    let (summary, stored) = close(&db, &fake, claim).await;
    let line = &summary.miners[0];
    assert_eq!(line.owed, Owed::new(Units::new(2_500)));
    let cited: Vec<u32> = line.models.iter().map(|m| m.rate.get()).collect();
    assert_eq!(cited, [2, 5_000]);
    // A restart and the auditor rebuild it from the ledger: the same two cards, the same bytes.
    audit_like_the_auditor(&db, &fake, &stored.bytes).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_reads_only_cited_cards() {
    let Some(db) = TestDb::new("a_close_reads_only_cited_cards").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.load_card(2, &posted_card(2, GLM, 3)).await;
    db.load_card(3, &posted_card(3, DEEPSEEK, 2)).await;
    // A card no build can read, which nothing cites: reading every card would stop the close.
    db.load_card(4, "version = 4\nmodel = \"a model of a later build\"\n").await;
    let fake = chain();
    // The zero-owed record cites its card too: the auditor recomputes it (a miner-side cut is
    // not what this is, so its card must say 0 tokens are owed 0).
    let work = [
        Settled::new(GLM, 2, 100, 300),
        Settled::new(DEEPSEEK, 1, 0, 0),
        Settled::new(GLM, 2, 10, 30),
    ];
    db.settle(1, &work).await;
    let claim = next_epoch(&fake).await;
    let facts = facts_of(&db, &fake, claim, PRICE).await.unwrap();
    let read: Vec<(u32, Model)> =
        facts.rates.iter().map(|c| (c.version().get(), c.model())).collect();
    assert_eq!(read, [(1, DEEPSEEK), (2, GLM)], "the cited cards, ascending, each once");
    let (_, stored) = close(&db, &fake, claim).await;
    audit_like_the_auditor(&db, &fake, &stored.bytes).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_cited_card_is_corrupt() {
    let Some(db) = TestDb::new("a_missing_cited_card_is_corrupt").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let fake = chain();
    db.settle(1, &[Settled::new(DEEPSEEK, 1, 10, 10), Settled::new(DEEPSEEK, 7, 10, 10)]).await;
    let claim = next_epoch(&fake).await;
    let refused = facts_of(&db, &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is not in the ledger")));
    // Also when the record owes nothing: the auditor could not recompute it.
    let Some(other) = TestDb::new("a_missing_cited_card_is_corrupt_0").await else { return };
    other.settle(1, &[Settled::new(DEEPSEEK, 7, 0, 0)]).await;
    let refused = facts_of(&other, &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is not in the ledger")));
    other.finish().await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_model_card_is_corrupt() {
    let Some(db) = TestDb::new("a_wrong_model_card_is_corrupt").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.load_card(2, &posted_card(2, GLM, 1)).await;
    let fake = chain();
    // Kimi's work under GLM's version: never priced as GLM.
    db.settle(1, &[Settled::new(DEEPSEEK, 1, 10, 10), Settled::new(Model::KimiK31Pro, 2, 10, 10)])
        .await;
    let claim = next_epoch(&fake).await;
    let refused = facts_of(&db, &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is another model's")));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn carry_only_work_needs_no_card() {
    let Some(db) = TestDb::new("carry_only_work_needs_no_card").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.load_card(2, "not a rate file at all").await;
    let fake = chain();
    db.settle(1, &[Settled::new(DEEPSEEK, 1, 700, 700)]).await;
    let first = next_epoch(&fake).await;
    let (summary, stored) = close(&db, &fake, first).await;
    // Settled with nothing credited: the whole claim is carried.
    let line = &summary.miners[0];
    let carried = PayoutRow {
        uid: line.uid,
        hotkey: line.hotkey,
        claim: line.claim,
        credited: Units::ZERO,
        carried: line.claim,
        dust_written_off: Owed::ZERO,
    };
    db.store.store_payouts(stored.key, &stored.hash, &[carried]).await.unwrap();
    // The next epoch has no work: its one line is the balance, and it cites no card.
    let second = next_epoch(&fake).await;
    let facts = facts_of(&db, &fake, second, PRICE).await.unwrap();
    assert!(facts.work.is_empty());
    assert!(facts.rates.is_empty(), "no work, no card read");
    assert_eq!(facts.miners.len(), 1);
    assert!(facts.miners[0].models.is_empty());
    let (summary, stored) = close(&db, &fake, second).await;
    assert_eq!(summary.miners[0].claim, Owed::new(Units::new(700)));
    audit_like_the_auditor(&db, &fake, &stored.bytes).await;
    db.finish().await;
}
