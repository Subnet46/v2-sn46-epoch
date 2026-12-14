//! A close reads the rate cards its work cites and no others (issue 01: reading "every card" read
//! the oldest 4,096, so once the price check had loaded more, the newest were dropped without an
//! error and every close of new work failed). Against Postgres.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation)]

mod common;

use common::{
    Ledger, PRICE, Settled, TestDb, VALIDATOR, audit_like_the_auditor, boundary, chain, close,
    facts_of, payouts_of, posted_card,
};
use sn46_epoch::EpochError;
use sn46_epoch::source::EpochSource;
use sn46_types::ids::Model;
use sn46_types::units::{Owed, Units};

const DEEPSEEK: Model = Model::DeepSeekV41Flash;
const GLM: Model = Model::Glm53Flash;

/// Asked before any connection is taken, so it needs no database.
#[tokio::test]
async fn more_cited_versions_than_a_close_may_cite_are_refused_by_name() {
    use sn46_epoch::source::RATE_CARDS_CITED_MAX;
    use sn46_epoch::store::Store;
    use sn46_types::ids::RateVersion;
    let store = Store::connect("postgres://nobody@127.0.0.1:1/none", 1).unwrap();
    let source = store.source(VALIDATOR);
    let cited = RATE_CARDS_CITED_MAX + 1;
    let versions: Vec<RateVersion> = (1..=cited as u32).map(RateVersion::new).collect();
    let refused = source.rate_cards(&versions).await;
    assert_eq!(refused, Err(EpochError::TooManyCards { cited }));
    assert_eq!(source.rate_cards(&[]).await, Ok(Vec::new()), "nothing cited, nothing read");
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
    let (fake, source) = (chain(), db.source(VALIDATOR));
    // Work under the newest card and under an old one, in one epoch.
    let work = [Settled::new(DEEPSEEK, 5_000, 1_000, 2_000), Settled::new(DEEPSEEK, 2, 500, 500)];
    db.settle(&work).await;
    let claim = boundary(&db, &fake).await;
    let (summary, stored) = close(&source, &fake, claim).await;
    let line = &summary.miners[0];
    assert_eq!(line.owed, Owed::new(Units::new(2_500)));
    let cited: Vec<u32> = line.models.iter().map(|m| m.rate.get()).collect();
    assert_eq!(cited, [2, 5_000]);
    // A restart and the auditor rebuild it from the ledger: the same two cards, the same bytes.
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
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
    let (fake, source) = (chain(), db.source(VALIDATOR));
    // The zero-owed record cites its card too: the auditor recomputes it (a miner-side cut is
    // not what this is, so its card must say 0 tokens are owed 0).
    let work = [
        Settled::new(GLM, 2, 100, 300),
        Settled::new(DEEPSEEK, 1, 0, 0),
        Settled::new(GLM, 2, 10, 30),
    ];
    db.settle(&work).await;
    let claim = boundary(&db, &fake).await;
    let facts = facts_of(&source, &fake, claim, PRICE).await.unwrap();
    let read: Vec<(u32, Model)> =
        facts.rates.iter().map(|c| (c.version().get(), c.model())).collect();
    assert_eq!(read, [(1, DEEPSEEK), (2, GLM)], "the cited cards, ascending, each once");
    let (_, stored) = close(&source, &fake, claim).await;
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_cited_card_is_corrupt() {
    let Some(db) = TestDb::new("a_missing_cited_card_is_corrupt").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    db.settle(&[Settled::new(DEEPSEEK, 1, 10, 10), Settled::new(DEEPSEEK, 7, 10, 10)]).await;
    let claim = boundary(&db, &fake).await;
    let refused = facts_of(&source, &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is not in the ledger")));
    // Also when the record owes nothing: the auditor could not recompute it.
    let Some(other) = TestDb::new("a_missing_cited_card_is_corrupt_0").await else { return };
    other.settle(&[Settled::new(DEEPSEEK, 7, 0, 0)]).await;
    other.record_watermark(sn46_epoch::key_of(&claim).unwrap()).await.unwrap();
    let refused = facts_of(&other.source(VALIDATOR), &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is not in the ledger")));
    other.finish().await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_model_card_is_corrupt() {
    let Some(db) = TestDb::new("a_wrong_model_card_is_corrupt").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.load_card(2, &posted_card(2, GLM, 1)).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    // Kimi's work under GLM's version: never priced as GLM.
    db.settle(&[Settled::new(DEEPSEEK, 1, 10, 10), Settled::new(Model::KimiK31Pro, 2, 10, 10)])
        .await;
    let claim = boundary(&db, &fake).await;
    let refused = facts_of(&source, &fake, claim, PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a cited rate card is another model's")));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn carry_only_work_needs_no_card() {
    let Some(db) = TestDb::new("carry_only_work_needs_no_card").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    db.load_card(2, "not a rate file at all").await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    db.settle(&[Settled::new(DEEPSEEK, 1, 700, 700)]).await;
    let first = boundary(&db, &fake).await;
    let (summary, stored) = close(&source, &fake, first).await;
    // Settled with nothing credited: the whole claim is carried.
    let carried = payouts_of(&summary, 700, None);
    source.store_payouts(stored.key, &stored.hash, &carried).await.unwrap();
    // The next epoch has no work: its one line is the balance, and it cites no card.
    let second = boundary(&db, &fake).await;
    let facts = facts_of(&source, &fake, second, PRICE).await.unwrap();
    assert!(facts.work.is_empty());
    assert!(facts.rates.is_empty(), "no work, no card read");
    assert_eq!(facts.miners.len(), 1);
    assert!(facts.miners[0].models.is_empty());
    let (summary, stored) = close(&source, &fake, second).await;
    assert_eq!(summary.miners[0].claim, Owed::new(Units::new(700)));
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
    db.finish().await;
}
