//! The contract of [`EpochSource`], written once and run against every implementation: the memory
//! ledger and Postgres (as the role `sn46_feed`). A case is a function over [`common::Ledger`];
//! `contract!` makes one test of it per implementation.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation, clippy::panic)]

mod common;

use common::{
    Ledger, MINER, PRICE, Settled, TestDb, VALIDATOR, audit_like_the_auditor, boundary, chain,
    close, facts_of, next_epoch, payouts_of, posted_card, summary_of,
};
use sn46_epoch::close::stored_price;
use sn46_epoch::mem::MemLedger;
use sn46_epoch::source::{
    Commit, EpochSource, Predecessor, RATE_CARDS_CITED_MAX, StoredSummary, Verdict,
};
use sn46_epoch::view::PoolPrice;
use sn46_epoch::{EpochError, key_of};
use sn46_types::ids::{Hotkey, Model, RateVersion};
use sn46_types::units::{Owed, Units};

const DEEPSEEK: Model = Model::DeepSeekV41Flash;
/// A second validator on the same ledger, and a third that has closed nothing yet.
const OTHER: Hotkey = Hotkey::from_public_key([3; 32]);
const NEW: Hotkey = Hotkey::from_public_key([4; 32]);

macro_rules! contract {
    ($($case:ident),* $(,)?) => {
        mod mem {
            $(#[tokio::test]
            async fn $case() {
                super::$case(&sn46_epoch::mem::MemLedger::default()).await;
            })*
        }
        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $case() {
                let Some(db) = super::TestDb::new(stringify!($case)).await else { return };
                super::$case(&db).await;
                db.finish().await;
            })*
        }
    };
}

contract!(
    a_watermark_is_recorded_once_and_is_the_same_for_every_validator,
    work_is_read_between_watermarks_in_journal_order_with_what_owes_nothing,
    only_the_rate_cards_asked_for_are_read,
    a_summary_is_stored_once_and_names_the_start_it_was_built_on,
    payout_lines_are_stored_once_and_other_lines_conflict,
    the_latest_verdict_on_a_summary_is_the_one_read,
    an_unsettled_previous_summary_refuses_the_next_close,
    a_stored_close_is_rebuilt_at_its_own_price,
    a_payable_record_that_says_zero_fails_the_audit_and_a_miner_cut_passes,
    a_reference_card_is_audited_on_the_expected_cache,
    four_models_close_and_audit_each_on_its_own_card,
    a_close_waits_while_its_watermark_is_missing,
    two_validators_with_equal_summary_hashes_keep_their_own_chains,
    a_lagging_validator_starts_from_the_reference_checkpoint,
    a_missed_boundary_gets_a_late_watermark_and_no_work_is_claimed_twice,
    idle_counts_ride_with_the_payout_lines,
    a_mode_a_commit_is_journalled_once_per_validator,
    a_legacy_chain_is_followed_by_a_first_summary_with_a_work_hash,
);

async fn a_watermark_is_recorded_once_and_is_the_same_for_every_validator<L: Ledger>(ledger: &L) {
    let source = ledger.source(VALIDATOR);
    assert_eq!(source.watermark_at(40).await, Ok(None), "a close waits for it");
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 10, 10); 2]).await;
    let first = ledger.record_watermark(40).await.unwrap();
    assert_eq!(first.to_seq, 2, "the journal's end");
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 10, 10)]).await;
    assert_eq!(ledger.record_watermark(40).await, Ok(first), "the first one stands");
    assert_eq!(source.watermark_at(40).await, Ok(Some(first)));
    let later = ledger.record_watermark(80).await.unwrap();
    assert_eq!(later.to_seq, 3);
    assert_eq!(ledger.source(OTHER).watermark_at(80).await, Ok(Some(later)));
    assert_eq!(source.watermark_at(60).await, Ok(None));
}

async fn work_is_read_between_watermarks_in_journal_order_with_what_owes_nothing<L: Ledger>(
    ledger: &L,
) {
    let paid = Settled { completion: 7, speed: Some(SPEED), ..Settled::new(DEEPSEEK, 1, 10, 10) };
    let says_zero = Settled { expected_cached: 4, ..Settled::new(Model::Glm53Flash, 2, 20, 0) };
    let cut = Settled { cut: true, ..Settled::new(Model::Qwen38_27b, 3, 30, 0) };
    ledger.settle(&[paid, says_zero, cut]).await;
    let source = ledger.source(VALIDATOR);
    // Every field of a row, as the journal's record gives it.
    let all = [paid.work(), says_zero.work(), cut.work()];
    assert_eq!(source.work(0, 3).await.unwrap(), all);
    assert!(all[1].pays && !all[2].pays, "what pays and what was cut, both owing nothing");
    assert_eq!(source.work(1, 2).await.unwrap(), all[1..2], "above the first, up to the second");
    assert_eq!(source.work(3, 3).await.unwrap(), []);
    assert_eq!(source.work(0, 99).await.unwrap(), all, "no more than the journal holds");
    assert_eq!(ledger.source(OTHER).work(0, 3).await.unwrap(), all, "the same for everyone");
}

const SPEED: sn46_types::routing::SpeedStep = sn46_types::routing::SpeedStep::OneAndAQuarter;

async fn only_the_rate_cards_asked_for_are_read<L: Ledger>(ledger: &L) {
    for version in 1..=3 {
        ledger.load_card(version, &posted_card(version, DEEPSEEK, u64::from(version))).await;
    }
    ledger.load_card(4, "not a rate file").await;
    let source = ledger.source(VALIDATOR);
    let versions = |cited: &[u32]| cited.iter().map(|v| RateVersion::new(*v)).collect::<Vec<_>>();
    let read = source.rate_cards(&versions(&[3, 1, 9])).await.unwrap();
    let got: Vec<u32> = read.iter().map(|card| card.version().get()).collect();
    assert_eq!(got, [1, 3], "ascending; a version the ledger does not hold is left out");
    assert_eq!(source.rate_cards(&[]).await, Ok(Vec::new()));
    assert!(matches!(source.rate_cards(&versions(&[4])).await, Err(EpochError::Rate(_))));
    let cited = RATE_CARDS_CITED_MAX + 1;
    let many: Vec<RateVersion> = (1..=cited as u32).map(RateVersion::new).collect();
    assert_eq!(source.rate_cards(&many).await, Err(EpochError::TooManyCards { cited }));
}

async fn a_summary_is_stored_once_and_names_the_start_it_was_built_on<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let first = boundary(ledger, &fake).await;
    assert_eq!(source.start(key_of(&first).unwrap()).await, Ok(None), "the ledger's first close");
    assert_eq!(source.latest_summary().await, Ok(None));
    let (summary, one) = close(&source, &fake, first).await;
    assert_eq!(one.previous, None);
    let resigned = StoredSummary { signature: vec![1; 64], ..one.clone() };
    assert_eq!(source.store_summary(&resigned).await, Ok(one.clone()), "the first one stands");
    assert_eq!(source.summary_at(one.key).await, Ok(Some(one.clone())));
    assert_eq!(source.latest_summary().await, Ok(Some(one.clone())));
    source.store_payouts(one.key, &one.hash, &payouts_of(&summary, 0, None)).await.unwrap();

    let second = boundary(ledger, &fake).await;
    let start = source.start(key_of(&second).unwrap()).await.unwrap().unwrap();
    assert_eq!((start.validator, &start.summary, start.to_seq), (VALIDATOR, &one, 1));
    assert_eq!(start.payouts.len(), 1);
    let (_, two) = summary_of(&facts_of(&source, &fake, second, PRICE).await.unwrap());
    let named = Predecessor { validator: VALIDATOR, key: one.key, hash: one.hash };
    assert_eq!(two.previous, Some(named));
    // A summary that names no predecessor, another chain's, or another summary is not stored.
    let refused = Err(EpochError::NotTheStart);
    let rootless = StoredSummary { previous: None, ..two.clone() };
    assert_eq!(source.store_summary(&rootless).await, refused);
    let foreign = Predecessor { validator: OTHER, ..named };
    let grafted = StoredSummary { previous: Some(foreign), ..two.clone() };
    assert_eq!(source.store_summary(&grafted).await, refused);
    let other = Predecessor { hash: [9; 32], ..named };
    let forked = StoredSummary { previous: Some(other), ..two.clone() };
    assert_eq!(source.store_summary(&forked).await, refused);
    assert_eq!(source.summary_at(two.key).await, Ok(None));
    assert_eq!(source.store_summary(&two).await, Ok(two.clone()));
    assert_eq!(source.summary_at(two.key).await, Ok(Some(two.clone())), "with its predecessor");
    assert_eq!(source.latest_summary().await, Ok(Some(two.clone())));
    // Stored, its close still starts where it was built from.
    assert_eq!(source.start(two.key).await, Ok(Some(start)));
}

async fn payout_lines_are_stored_once_and_other_lines_conflict<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let claim = boundary(ledger, &fake).await;
    let (summary, stored) = close(&source, &fake, claim).await;
    assert_eq!(source.payout_rows(stored.key).await, Ok(Vec::new()), "not settled yet");
    let rows = payouts_of(&summary, 30, None);
    let lines = source.store_payouts(stored.key, &stored.hash, &rows).await.unwrap();
    assert_eq!(lines, [(stored.hash, rows[0])]);
    assert_eq!(rows[0].hotkey, MINER);
    let again = source.store_payouts(stored.key, &stored.hash, &rows).await;
    assert_eq!(again, Ok(lines.clone()), "a rerun after a crash finds its own lines");
    let conflict = Err(EpochError::Corrupt("other payout lines are stored for this epoch"));
    let others = payouts_of(&summary, 31, None);
    assert_eq!(source.store_payouts(stored.key, &stored.hash, &others).await, conflict);
    assert_eq!(source.store_payouts(stored.key, &[8; 32], &rows).await, conflict);
    assert_eq!(source.store_payouts(stored.key, &stored.hash, &[]).await, conflict);
    assert_eq!(source.payout_rows(stored.key).await, Ok(lines), "the first lines stand");
}

async fn the_latest_verdict_on_a_summary_is_the_one_read<L: Ledger>(ledger: &L) {
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    let claim = boundary(ledger, &fake).await;
    let (_, stored) = close(&source, &fake, claim).await;
    let (key, hash) = (stored.key, stored.hash);
    assert_eq!(source.verdict(key, &hash).await, Ok(None));
    let verdict = |ok: bool, reason: &str| Verdict {
        key,
        hash,
        ok,
        reason: reason.into(),
        signature: Verdict::signed_bytes(key, &hash, ok),
    };
    source.insert_verdict(&verdict(false, "price"), 1).await.unwrap();
    assert_eq!(source.verdict(key, &hash).await, Ok(Some(verdict(false, "price"))));
    // A re-audit adds a verdict; the latest is the one that counts.
    source.insert_verdict(&verdict(true, ""), 2).await.unwrap();
    assert_eq!(source.verdict(key, &hash).await, Ok(Some(verdict(true, ""))));
    assert_eq!(source.verdict(key, &[7; 32]).await, Ok(None), "a verdict is on one hash");
}

async fn an_unsettled_previous_summary_refuses_the_next_close<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    // A summary with no lines carries nothing and needs no settlement.
    let empty = boundary(ledger, &fake).await;
    let (summary, _) = close(&source, &fake, empty).await;
    assert!(summary.miners.is_empty());
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let worked = boundary(ledger, &fake).await;
    let (summary, stored) = close(&source, &fake, worked).await;
    assert_eq!(summary.miners.len(), 1);
    // One with lines must be settled before the next close: its balances are the start.
    let next = boundary(ledger, &fake).await;
    assert_eq!(facts_of(&source, &fake, next, PRICE).await, Err(EpochError::Unsettled));
    source.store_payouts(stored.key, &stored.hash, &payouts_of(&summary, 40, None)).await.unwrap();
    let facts = facts_of(&source, &fake, next, PRICE).await.unwrap();
    assert_eq!(facts.miners[0].balance_before, Owed::new(Units::new(40)));
    assert_eq!((facts.watermarks.from_seq(), facts.watermarks.to_seq()), (1, 1));
    let (_, stored) = close(&source, &fake, next).await;
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
}

async fn a_stored_close_is_rebuilt_at_its_own_price<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let claim = boundary(ledger, &fake).await;
    let key = key_of(&claim).unwrap();
    assert_eq!(stored_price(&source, key).await, Ok(None), "a first close needs a quote");
    let (summary, stored) = close(&source, &fake, claim).await;
    let price = stored_price(&source, key).await.unwrap().unwrap();
    assert_eq!(price, PoolPrice::UnitsPerAlpha(summary.pool.units_per_alpha()));
    // A restart with another quote in hand still rebuilds the stored bytes from the stored price.
    let requoted = facts_of(&source, &fake, claim, PoolPrice::TaoUsdCents(7)).await.unwrap();
    assert_ne!(summary_of(&requoted).1.bytes, stored.bytes);
    let rebuilt = facts_of(&source, &fake, claim, price).await.unwrap();
    assert_eq!(summary_of(&rebuilt).1, stored);
}

async fn a_payable_record_that_says_zero_fails_the_audit_and_a_miner_cut_passes<L: Ledger>(
    ledger: &L,
) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    // A stream the miner's own side cut owes nothing, and says so: it passes.
    let cut = Settled { cut: true, ..Settled::new(DEEPSEEK, 1, 50, 0) };
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100), cut]).await;
    let honest = boundary(ledger, &fake).await;
    let (summary, stored) = close(&source, &fake, honest).await;
    assert_eq!(summary.miners[0].models[0].requests, 1, "what owes nothing adds no line");
    assert_eq!(audit_like_the_auditor(&source, &fake, &stored.bytes).await, Ok(()));
    source.store_payouts(stored.key, &stored.hash, &payouts_of(&summary, 0, None)).await.unwrap();
    // An answer that pays and is recorded as owing 0: in the work, so the auditor finds it.
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 0)]).await;
    let short = boundary(ledger, &fake).await;
    let facts = facts_of(&source, &fake, short, PRICE).await.unwrap();
    assert_eq!(facts.work.len(), 1, "the record that owes nothing is read");
    assert!(facts.work[0].pays);
    let (summary, stored) = close(&source, &fake, short).await;
    assert!(summary.miners.is_empty());
    let found = audit_like_the_auditor(&source, &fake, &stored.bytes).await;
    let found = found.unwrap_err();
    assert!(found.starts_with("owed: settlement 0 pays Some(Amount(Units(100)"), "{found}");
}

/// The first reference card's shape (ADR 0027): 1500 / 45 / 7100 under a price of 3000 / 54 /
/// 12000.
const REFERENCE: &str = r#"version = 3
model = "deepseek-ai/DeepSeek-V4.1-Flash-1017"
price = { prompt = 3000, cached = 54, completion = 12000 }
bonus_min = 10
bonus_max = 20
reference = { prompt = 1500, cached = 45, completion = 7100 }

[provider_costs]
deepinfra = { prompt = 1400, cached = 40, completion = 4200 }
"#;

async fn a_reference_card_is_audited_on_the_expected_cache<L: Ledger>(ledger: &L) {
    ledger.load_card(3, REFERENCE).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    // 100 prompt (60 expected warm), 20 output: (60 x 45 + 40 x 1500 + 20 x 7100) x 1.1.
    let warm =
        Settled { completion: 20, expected_cached: 60, ..Settled::new(DEEPSEEK, 3, 100, 225_170) };
    ledger.settle(&[warm]).await;
    let claim = boundary(ledger, &fake).await;
    let facts = facts_of(&source, &fake, claim, PRICE).await.unwrap();
    assert_eq!(facts.work[0].expected_cached, 60, "the cache basis reaches the auditor");
    let (summary, stored) = close(&source, &fake, claim).await;
    assert_eq!(audit_like_the_auditor(&source, &fake, &stored.bytes).await, Ok(()));
    source.store_payouts(stored.key, &stored.hash, &payouts_of(&summary, 0, None)).await.unwrap();
    // The same owed with no expected cache recorded: the basis is all fresh, 321,200.
    ledger.settle(&[Settled { expected_cached: 0, ..warm }]).await;
    let claim = boundary(ledger, &fake).await;
    let (_, stored) = close(&source, &fake, claim).await;
    let found = audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap_err();
    assert!(found.starts_with("owed: settlement 0 pays Some(Amount(Units(321200)"), "{found}");
}

async fn four_models_close_and_audit_each_on_its_own_card<L: Ledger>(ledger: &L) {
    // One card per model, versions unique across models (ADR 0028), paying 1 to 4 units a token.
    let mut work = Vec::new();
    for (model, n) in Model::ALL.into_iter().zip(1u32..) {
        ledger.load_card(n, &posted_card(n, model, u64::from(n))).await;
        work.push(Settled::new(model, n, 100, 100 * u64::from(n)));
    }
    work.reverse(); // the ledger's order is not the summary's
    ledger.settle(&work).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    let claim = boundary(ledger, &fake).await;
    let facts = facts_of(&source, &fake, claim, PRICE).await.unwrap();
    assert_eq!(facts.rates.len(), 4);
    let (summary, stored) = close(&source, &fake, claim).await;
    let line = &summary.miners[0];
    let models: Vec<Model> = line.models.iter().map(|m| m.model).collect();
    assert_eq!(models, Model::ALL, "one line per model, in code order");
    assert_eq!(line.owed, Owed::new(Units::new(1_000)));
    assert_eq!(audit_like_the_auditor(&source, &fake, &stored.bytes).await, Ok(()));
}

async fn two_validators_with_equal_summary_hashes_keep_their_own_chains<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, ours, theirs) = (chain(), ledger.source(VALIDATOR), ledger.source(OTHER));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let first = boundary(ledger, &fake).await;
    // Both close the same work at the same price: the same bytes, the same hash.
    let (summary, one) = close(&ours, &fake, first).await;
    assert_eq!(close(&theirs, &fake, first).await.1, one);
    // Their rows landed differently: ours left 30 unpaid, theirs paid in full.
    ours.store_payouts(one.key, &one.hash, &payouts_of(&summary, 30, Some(0))).await.unwrap();
    theirs.store_payouts(one.key, &one.hash, &payouts_of(&summary, 0, Some(0))).await.unwrap();

    let second = boundary(ledger, &fake).await;
    let key = key_of(&second).unwrap();
    let from_ours = ours.start(key).await.unwrap().unwrap();
    let from_theirs = theirs.start(key).await.unwrap().unwrap();
    assert_eq!(from_ours.summary.hash, from_theirs.summary.hash, "one hash");
    assert_eq!((from_ours.validator, from_theirs.validator), (VALIDATOR, OTHER), "two chains");
    assert_eq!(from_ours.payouts[0].1.carried, Owed::new(Units::new(30)));
    assert_eq!(from_theirs.payouts[0].1.carried, Owed::ZERO);
    // So each close starts from what its own validator was paid.
    let our_facts = facts_of(&ours, &fake, second, PRICE).await.unwrap();
    let their_facts = facts_of(&theirs, &fake, second, PRICE).await.unwrap();
    assert_eq!(our_facts.miners[0].balance_before, Owed::new(Units::new(30)));
    assert!(their_facts.miners.is_empty());
    assert_eq!(our_facts.earlier.as_ref().map(|e| e.validator), Some(VALIDATOR));
    assert_eq!(their_facts.earlier.as_ref().map(|e| e.validator), Some(OTHER));
    // A summary of theirs built on our chain is refused, equal hash or not.
    let (_, theirs_two) = summary_of(&their_facts);
    let on_ours = Predecessor { validator: VALIDATOR, key: one.key, hash: one.hash };
    let grafted = StoredSummary { previous: Some(on_ours), ..theirs_two.clone() };
    assert_eq!(theirs.store_summary(&grafted).await, Err(EpochError::NotTheStart));
    let (_, ours_two) = close(&ours, &fake, second).await;
    assert_eq!(theirs.store_summary(&theirs_two).await, Ok(theirs_two.clone()));
    assert_eq!(ours_two.previous, Some(on_ours));
    assert_eq!(theirs_two.previous, Some(Predecessor { validator: OTHER, ..on_ours }));
    assert_ne!(ours_two.hash, theirs_two.hash);
    // Stored, each still starts on its own chain, and reads only its own.
    assert_eq!(ours.start(key).await, Ok(Some(from_ours)));
    assert_eq!(theirs.start(key).await, Ok(Some(from_theirs)));
    assert_eq!(ours.summary_at(key).await, Ok(Some(ours_two)));
    assert_eq!(theirs.latest_summary().await, Ok(Some(theirs_two)));
    assert_eq!(ledger.source(NEW).summary_at(key).await, Ok(None));
    assert_eq!(ledger.source(NEW).payout_rows(one.key).await, Ok(Vec::new()));
}

async fn a_lagging_validator_starts_from_the_reference_checkpoint<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    ledger.set_reference(VALIDATOR).await;
    let (fake, ours, lagging) = (chain(), ledger.source(VALIDATOR), ledger.source(OTHER));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let first = boundary(ledger, &fake).await;
    let (summary, one) = close(&ours, &fake, first).await;
    // The lagging validator closed the first epoch too, with other bytes, and never settled it.
    let facts = facts_of(&lagging, &fake, first, PoolPrice::TaoUsdCents(2)).await.unwrap();
    let (_, stale) = summary_of(&facts);
    assert_ne!(stale.hash, one.hash);
    lagging.store_summary(&stale).await.unwrap();
    ours.store_payouts(one.key, &one.hash, &payouts_of(&summary, 30, Some(2))).await.unwrap();
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 50, 50)]).await;
    let second = boundary(ledger, &fake).await;
    let (summary, two) = close(&ours, &fake, second).await;

    let third = boundary(ledger, &fake).await;
    let key = key_of(&third).unwrap();
    // The reference's second summary is not settled: no checkpoint newer than its own summary.
    let own = lagging.start(key).await.unwrap().unwrap();
    assert_eq!((own.validator, &own.summary), (OTHER, &stale));
    assert_eq!(facts_of(&lagging, &fake, third, PRICE).await, Err(EpochError::Unsettled));
    // A validator with nothing of its own starts from the reference's latest settled one.
    let fresh = ledger.source(NEW).start(key).await.unwrap().unwrap();
    assert_eq!((fresh.validator, &fresh.summary), (VALIDATOR, &one), "the unsettled is skipped");
    // Settled, the second is the checkpoint, newer than the lagging validator's own summary.
    let rows = payouts_of(&summary, 10, Some(0));
    ours.store_payouts(two.key, &two.hash, &rows).await.unwrap();
    let check = lagging.start(key).await.unwrap().unwrap();
    assert_eq!((check.validator, &check.summary, check.to_seq), (VALIDATOR, &two, 2));
    assert_eq!(check.payouts, [(two.hash, rows[0])], "the reference's lines, idle counts too");
    let idle = check.idle_before().unwrap();
    assert_eq!((idle.epoch(), idle.counts()), (second, &[(MINER, 0)][..]));
    // Its close is the reference's own, byte for byte: same range, same balances, same chain.
    let (_, ours_three) = close(&ours, &fake, third).await;
    let (_, their_three) = close(&lagging, &fake, third).await;
    assert_eq!(their_three, ours_three);
    let on_reference = Predecessor { validator: VALIDATOR, key: two.key, hash: two.hash };
    assert_eq!(their_three.previous, Some(on_reference));
    audit_like_the_auditor(&lagging, &fake, &their_three.bytes).await.unwrap();
    // Stored, its close keeps that start, whatever the reference settles since.
    let summary = sn46_types::epoch::EpochSummary::parse(&ours_three.bytes).unwrap();
    let rows = payouts_of(&summary, 0, Some(0));
    ours.store_payouts(ours_three.key, &ours_three.hash, &rows).await.unwrap();
    assert_eq!(lagging.start(key).await, Ok(Some(check)));
    // And its next close starts from its own summary.
    let fourth = boundary(ledger, &fake).await;
    let next = lagging.start(key_of(&fourth).unwrap()).await.unwrap().unwrap();
    assert_eq!((next.validator, next.summary), (OTHER, their_three));
}

async fn a_missed_boundary_gets_a_late_watermark_and_no_work_is_claimed_twice<L: Ledger>(
    ledger: &L,
) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    // Two boundaries pass with nobody recording them; work goes on.
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100); 2]).await;
    let first = next_epoch(&fake).await;
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let second = next_epoch(&fake).await;
    let (key_one, key_two) = (key_of(&first).unwrap(), key_of(&second).unwrap());
    assert_eq!(source.watermark_at(key_one).await, Ok(None), "the closes wait");
    // The boundary job returns: each missed boundary gets its watermark, at that moment's end.
    let late = ledger.record_watermark(key_one).await.unwrap();
    assert_eq!(late.to_seq, 3, "later work than the epoch's own falls into it");
    assert_eq!(ledger.record_watermark(key_two).await.unwrap().to_seq, 3);
    assert_eq!(ledger.record_watermark(key_one).await, Ok(late));
    let between = ledger.record_watermark(key_one + 1).await;
    assert_eq!(between, Err(EpochError::WatermarkOrder), "never below a recorded epoch");
    // The backlog is covered once: the first close takes all three, the second none.
    let (summary, one) = close(&source, &fake, first).await;
    assert_eq!(summary.miners[0].models[0].requests, 3);
    source.store_payouts(one.key, &one.hash, &payouts_of(&summary, 0, Some(0))).await.unwrap();
    let (summary, two) = close(&source, &fake, second).await;
    assert_eq!((summary.watermarks.from_seq(), summary.watermarks.to_seq()), (3, 3));
    assert!(summary.miners.is_empty());
    audit_like_the_auditor(&source, &fake, &two.bytes).await.unwrap();
    // And the next boundary, recorded on time, takes up where they ended.
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let third = boundary(ledger, &fake).await;
    let (summary, _) = close(&source, &fake, third).await;
    assert_eq!((summary.watermarks.from_seq(), summary.watermarks.to_seq()), (3, 4));
}

async fn idle_counts_ride_with_the_payout_lines<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    let first = boundary(ledger, &fake).await;
    let (summary, one) = close(&source, &fake, first).await;
    let rows = payouts_of(&summary, 30, Some(7));
    let lines = source.store_payouts(one.key, &one.hash, &rows).await.unwrap();
    assert_eq!(lines[0].1.idle_epochs, Some(7));
    let other_count = payouts_of(&summary, 30, Some(8));
    assert!(source.store_payouts(one.key, &one.hash, &other_count).await.is_err());
    // A restarted signer settles the next epoch from the stored counts.
    let second = boundary(ledger, &fake).await;
    let start = source.start(key_of(&second).unwrap()).await.unwrap().unwrap();
    let idle = start.idle_before().unwrap();
    assert_eq!((idle.epoch(), idle.counts()), (first, &[(MINER, 7)][..]));
    // Lines stored before the counts were have none: every hotkey starts from zero.
    let (summary, two) = close(&source, &fake, second).await;
    source.store_payouts(two.key, &two.hash, &payouts_of(&summary, 30, None)).await.unwrap();
    let third = boundary(ledger, &fake).await;
    let start = source.start(key_of(&third).unwrap()).await.unwrap().unwrap();
    assert_eq!(start.payouts[0].1.idle_epochs, None);
    assert!(start.idle_before().unwrap().counts().is_empty());
}

async fn a_mode_a_commit_is_journalled_once_per_validator<L: Ledger>(ledger: &L) {
    let (ours, theirs) = (ledger.source(VALIDATOR), ledger.source(OTHER));
    let commit = Commit { key: 40, row_hash: [3; 32], reveal_round: 77, commit_block: None };
    assert_eq!(ours.commit_at(40).await, Ok(None));
    assert_eq!(ours.commit_landed(40, 5).await, Ok(None), "nothing journalled, nothing landed");
    assert_eq!(ours.record_commit(&commit).await, Ok(commit));
    assert_eq!(ours.record_commit(&commit).await, Ok(commit));
    // Another row for the same epoch does not replace it: the answer is what is journalled.
    let other = Commit { row_hash: [4; 32], reveal_round: 78, ..commit };
    assert_eq!(ours.record_commit(&other).await, Ok(commit));
    let landed = Commit { commit_block: Some(1_234), ..commit };
    assert_eq!(ours.commit_landed(40, 1_234).await, Ok(Some(landed)));
    assert_eq!(ours.commit_landed(40, 9_999).await, Ok(Some(landed)), "the first block stands");
    assert_eq!(ours.commit_at(40).await, Ok(Some(landed)));
    assert_eq!(theirs.commit_at(40).await, Ok(None), "each validator's journal is its own");
    assert_eq!(theirs.record_commit(&other).await, Ok(other));
}

async fn a_close_waits_while_its_watermark_is_missing<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    // The epoch ended on the chain, and the boundary job has not recorded it: nothing to close
    // over. A source has no way to record one itself; the close asks again.
    let claim = next_epoch(&fake).await;
    let key = key_of(&claim).unwrap();
    assert_eq!(source.watermark_at(key).await, Ok(None));
    assert_eq!(source.watermark_at(key).await, Ok(None), "asking records nothing");
    assert_eq!(source.summary_at(key).await, Ok(None));
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
    // Recorded late, it covers what was settled meanwhile; then the close goes through.
    let recorded = ledger.record_watermark(key).await.unwrap();
    assert_eq!((recorded.to_seq, recorded.work_recorded), (2, true));
    assert_eq!(source.watermark_at(key).await, Ok(Some(recorded)));
    let (summary, _) = close(&source, &fake, claim).await;
    assert_eq!(summary.miners[0].models[0].requests, 2);
}

async fn a_legacy_chain_is_followed_by_a_first_summary_with_a_work_hash<L: Ledger>(ledger: &L) {
    ledger.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    ledger.set_reference(VALIDATOR).await;
    let (fake, ours, new) = (chain(), ledger.source(VALIDATOR), ledger.source(NEW));
    // Two closes from before work sets were recorded, as the seeded ledger holds them: a
    // watermark with no work set, a summary with no work hash, payout lines with no idle count.
    let mut legacy = Vec::new();
    for owed in [100, 60] {
        ledger.settle(&[Settled::new(DEEPSEEK, 1, owed, owed)]).await;
        let claim = next_epoch(&fake).await;
        let recorded = ledger.record_legacy_watermark(key_of(&claim).unwrap()).await.unwrap();
        assert!(!recorded.work_recorded);
        let (summary, stored) = close(&ours, &fake, claim).await;
        assert_eq!(summary.work, None);
        let rows = payouts_of(&summary, 30, None);
        ours.store_payouts(stored.key, &stored.hash, &rows).await.unwrap();
        legacy.push(stored);
    }
    assert_eq!(
        legacy[1].previous.map(|p| (p.validator, p.hash)),
        Some((VALIDATOR, legacy[0].hash))
    );
    // The first close with a work set continues the last legacy summary, for the reference
    // validator and for one that starts now alike.
    ledger.settle(&[Settled::new(DEEPSEEK, 1, 50, 50)]).await;
    let claim = boundary(ledger, &fake).await;
    let last = Predecessor { validator: VALIDATOR, key: legacy[1].key, hash: legacy[1].hash };
    let (summary, first) = close(&ours, &fake, claim).await;
    assert!(summary.work.is_some());
    assert_eq!(first.previous, Some(last));
    assert_eq!((summary.watermarks.from_seq(), summary.watermarks.to_seq()), (2, 3));
    assert_eq!(summary.miners[0].claim, Owed::new(Units::new(80)), "50 and the 30 carried");
    let start = new.start(first.key).await.unwrap().unwrap();
    assert!(start.idle_before().unwrap().counts().is_empty(), "legacy lines count from zero");
    assert_eq!(close(&new, &fake, claim).await.1, first);
    // The legacy closes still rebuild and audit, from the journal, after work sets began.
    for stored in legacy.iter().chain([&first]) {
        audit_like_the_auditor(&ours, &fake, &stored.bytes).await.unwrap();
    }
}

/// The work sets are the endpoint's to serve and nobody's to change: the endpoint's own role
/// cannot, and a close refuses one that was changed anyway.
#[tokio::test(flavor = "multi_thread")]
async fn a_tampered_work_set_is_refused() {
    use diesel_async::RunQueryDsl;
    let Some(db) = TestDb::new("a_tampered_work_set_is_refused").await else { return };
    db.load_card(1, &posted_card(1, DEEPSEEK, 1)).await;
    let (fake, source) = (chain(), db.source(VALIDATOR));
    let mut claims = Vec::new();
    for _ in 0..3 {
        db.settle(&[Settled::new(DEEPSEEK, 1, 100, 100)]).await;
        claims.push(boundary(&db, &fake).await);
    }
    // One close over three epochs' work sets, which tile its range.
    let facts = facts_of(&source, &fake, claims[2], PRICE).await.unwrap();
    assert_eq!((facts.work.len(), facts.watermarks.to_seq()), (3, 3));
    let change = "UPDATE validator.epoch_work SET blob = set_byte(blob, 90, 1)";
    let denied = diesel::sql_query(change).execute(&mut db.feed().await).await;
    assert!(denied.unwrap_err().to_string().contains("permission denied"));
    let first = format!("{change} WHERE epoch = {}", key_of(&claims[0]).unwrap());
    // Changed bytes under the stored hash.
    assert_eq!(db.sql(&first).await, Ok(1));
    let refused = facts_of(&source, &fake, claims[2], PRICE).await;
    assert_eq!(refused, Err(EpochError::Corrupt("a work set does not match its hash")));
    // Changed bytes and their hash with them: the close reads it, and its summary would not
    // carry the hash the honest ones do.
    db.sql("UPDATE validator.epoch_work SET sha256 = sha256(blob)").await.unwrap();
    let forged = facts_of(&source, &fake, claims[2], PRICE).await.unwrap();
    assert_ne!(forged.work_hash, facts.work_hash);
    assert!(audit_like_the_auditor(&source, &fake, &summary_of(&facts).1.bytes).await.is_err());
    // A work set gone from the middle of the range.
    let gone =
        format!("DELETE FROM validator.epoch_work WHERE epoch = {}", key_of(&claims[1]).unwrap());
    assert_eq!(db.sql(&gone).await, Ok(1));
    let refused = facts_of(&source, &fake, claims[2], PRICE).await;
    let untiled = EpochError::Corrupt("the work sets do not tile the range of the close");
    assert_eq!(refused, Err(untiled));
    db.finish().await;
}

/// The memory ledger keeps the limits and the rules of the real one where a test could
/// otherwise lean on it: versions load once, the work hash is in every summary it closes.
#[tokio::test]
async fn the_memory_ledger_loads_a_version_once_and_records_every_work_set() {
    let ledger = MemLedger::default();
    assert!(ledger.load_card(1, posted_card(1, DEEPSEEK, 1).as_bytes()));
    assert!(!ledger.load_card(1, posted_card(1, DEEPSEEK, 2).as_bytes()), "a version loads once");
    let (fake, source) = (chain(), ledger.source(VALIDATOR));
    ledger.settle(Settled::new(DEEPSEEK, 1, 100, 100).work());
    let claim = boundary(&ledger, &fake).await;
    let (summary, stored) = close(&source, &fake, claim).await;
    assert_eq!(summary.miners[0].owed, Owed::new(Units::new(100)), "the first card's rate");
    assert!(summary.work.is_some());
    // The audit holds the summary to the work set: another hash is another summary.
    let mut forged = summary.clone();
    forged.work = Some([1; 32]);
    let found = audit_like_the_auditor(&source, &fake, &forged.to_bytes()).await;
    assert_eq!(found, Err("recomputed: not the work set recorded for these watermarks".into()));
    audit_like_the_auditor(&source, &fake, &stored.bytes).await.unwrap();
}
