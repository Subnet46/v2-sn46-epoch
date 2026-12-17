//! Settled work folded into what the payout core builds a summary from. Pure: the signer and the
//! auditor fold the same rows the same way, so their summaries can be compared byte for byte.

use std::collections::{BTreeMap, BTreeSet};

use sn46_payout::summary::MinerInput;
use sn46_types::epoch::ModelLine;
use sn46_types::ids::{Hotkey, Model, Provider, RateVersion, Uid};
use sn46_types::routing::SpeedStep;
use sn46_types::units::{Owed, RateCard, TokenCounts, Tokens, Units};

use crate::EpochError;

/// One settled attempt that owes a miner, as the ledger journal has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    pub hotkey: Hotkey,
    pub uid: Uid,
    pub model: Model,
    pub rate: RateVersion,
    pub tokens: Tokens,
    pub owed: Owed,
    /// What the auditor recomputes `owed` from, with the card and the tokens (ADR 0003 addendum).
    pub provider: Provider,
    pub speed: Option<SpeedStep>,
    /// The outcome pays the miner (not a miner-side cut); one that does not owes 0.
    pub pays: bool,
    /// The router's expected cached tokens a reference card pays on (ADR 0027); 0 otherwise.
    pub expected_cached: u64,
}

/// A settlement whose recorded `owed` is not what its rate card pays for its tokens, provider and
/// speed step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwedMismatch {
    /// Its place in the epoch's work, in journal order.
    pub index: usize,
    pub recorded: Owed,
    /// `None` when the ledger holds no card for its model and rate version.
    pub recomputed: Option<Owed>,
}

/// The first settlement in `work` whose owed does not follow its card (`RateCard::owed`): the
/// independent recompute the auditor runs on every miner record inside the watermarks: one whose
/// outcome pays must equal its card's figure, one that does not must owe 0.
pub fn owed_mismatch(work: &[Work], rates: &[RateCard]) -> Option<OwedMismatch> {
    work.iter().enumerate().find_map(|(index, w)| {
        let card = rates.iter().find(|c| c.model() == w.model && c.version() == w.rate);
        let recomputed = card.map(|c| {
            if w.pays {
                c.owed(w.provider, w.speed, w.tokens, w.expected_cached)
            } else {
                Owed::ZERO
            }
        });
        debug_assert!(index < work.len());
        (recomputed != Some(w.owed)).then_some(OwedMismatch { index, recorded: w.owed, recomputed })
    })
}

/// The rate versions `work` cites, ascending, each once: those that owe nothing included, since
/// the auditor recomputes them too.
pub fn cited_versions(work: &[Work]) -> Vec<RateVersion> {
    let cited: BTreeSet<RateVersion> = work.iter().map(|w| w.rate).collect();
    debug_assert!(cited.len() <= work.len());
    cited.into_iter().collect()
}

/// `cards`, as a source answered for [`cited_versions`], checked against `work`: every
/// settlement's version has a card and it is its model's (versions are unique across models, ADR
/// 0028: work of one model under another's version is never priced as the other), and no card is
/// there twice or uncited. Ascending by version.
pub fn cited_cards(work: &[Work], cards: Vec<RateCard>) -> Result<Vec<RateCard>, EpochError> {
    let by_version: BTreeMap<RateVersion, RateCard> =
        cards.iter().map(|card| (card.version(), *card)).collect();
    if by_version.len() != cards.len() {
        return Err(EpochError::Corrupt("a rate card was read twice"));
    }
    let mut cited = BTreeSet::new();
    for w in work {
        let card = by_version
            .get(&w.rate)
            .ok_or(EpochError::Corrupt("a cited rate card is not in the ledger"))?;
        if card.model() != w.model {
            return Err(EpochError::Corrupt("a cited rate card is another model's"));
        }
        cited.insert(w.rate);
    }
    if cited.len() != by_version.len() {
        return Err(EpochError::Corrupt("a rate card nothing cites was read"));
    }
    let cards: Vec<RateCard> = by_version.into_values().collect();
    debug_assert!(cards.is_sorted_by(|a, b| a.version() < b.version()));
    Ok(cards)
}

/// What the previous settlement left a miner with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Balance {
    pub hotkey: Hotkey,
    pub uid: Uid,
    pub carried: Owed,
}

/// Per miner: the UID it last served under and its sums per (model, rate version).
type Served = BTreeMap<Hotkey, (Uid, BTreeMap<(Model, RateVersion), Sum>)>;

#[derive(Debug, Default)]
struct Sum {
    requests: u64,
    tokens: TokenCounts,
    owed: u64,
}

fn add_tokens(sum: &mut TokenCounts, t: Tokens) -> Option<()> {
    sum.prompt = sum.prompt.checked_add(t.prompt())?;
    sum.cached = sum.cached.checked_add(t.cached())?;
    sum.completion = sum.completion.checked_add(t.completion())?;
    sum.reasoning = sum.reasoning.checked_add(t.reasoning())?;
    Some(())
}

/// One input per miner that served or carries a balance: model lines summed per (model, rate
/// version), the balance carried in, and the UID it last served under.
pub fn miner_inputs(work: &[Work], balances: &[Balance]) -> Result<Vec<MinerInput>, EpochError> {
    let mut lines: Served = BTreeMap::new();
    // A record that owes nothing adds no line: the summary is what miners are owed.
    for w in work.iter().filter(|w| w.owed != Owed::ZERO) {
        let entry = lines.entry(w.hotkey).or_insert_with(|| (w.uid, BTreeMap::new()));
        entry.0 = w.uid;
        let sum = entry.1.entry((w.model, w.rate)).or_default();
        sum.requests = sum.requests.checked_add(1).ok_or(EpochError::Range("requests"))?;
        add_tokens(&mut sum.tokens, w.tokens).ok_or(EpochError::Range("tokens"))?;
        sum.owed = sum.owed.checked_add(w.owed.units().get()).ok_or(EpochError::Range("owed"))?;
    }
    let carried: BTreeMap<Hotkey, Balance> = balances.iter().map(|b| (b.hotkey, *b)).collect();
    let hotkeys: BTreeSet<Hotkey> = lines.keys().chain(carried.keys()).copied().collect();
    let mut inputs = Vec::with_capacity(hotkeys.len());
    for hotkey in hotkeys {
        let balance = carried.get(&hotkey);
        let served = lines.remove(&hotkey);
        let last_uid = served.as_ref().map(|(uid, _)| *uid).or(balance.map(|b| b.uid));
        let models = served.map_or_else(Vec::new, |(_, m)| model_lines(m)).into_iter();
        let models = models.collect::<Result<Vec<_>, _>>()?;
        let balance_before = balance.map_or(Owed::ZERO, |b| b.carried);
        if models.is_empty() && balance_before == Owed::ZERO {
            continue; // nothing served and nothing carried: no line (summary rule)
        }
        inputs.push(MinerInput {
            hotkey,
            last_uid: last_uid.ok_or(EpochError::Corrupt("a miner without a UID"))?,
            balance_before,
            models,
        });
    }
    debug_assert!(
        inputs.windows(2).all(|w| w.first().map(|a| a.hotkey) < w.last().map(|b| b.hotkey))
    );
    Ok(inputs)
}

fn model_lines(sums: BTreeMap<(Model, RateVersion), Sum>) -> Vec<Result<ModelLine, EpochError>> {
    sums.into_iter()
        .map(|((model, rate), sum)| {
            let tokens = Tokens::new(sum.tokens).map_err(|_| EpochError::Corrupt("tokens"))?;
            Ok(ModelLine {
                model,
                rate,
                requests: sum.requests,
                tokens,
                owed: Owed::new(Units::new(sum.owed)),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hot(n: u8) -> Hotkey {
        Hotkey::from_public_key([n; 32])
    }

    fn work(n: u8, owed: u64) -> Work {
        Work {
            expected_cached: 0,
            hotkey: hot(n),
            uid: Uid::new(u16::from(n)),
            model: Model::DeepSeekV41Flash,
            rate: RateVersion::new(1),
            tokens: Tokens::uncached(100, 20),
            owed: Owed::new(Units::new(owed)),
            provider: Provider::DeepInfra,
            speed: None,
            pays: true,
        }
    }

    #[test]
    fn work_is_summed_per_miner_and_rate_and_balances_ride_along() {
        let balances = [
            Balance { hotkey: hot(3), uid: Uid::new(3), carried: Owed::new(Units::new(9)) },
            Balance { hotkey: hot(4), uid: Uid::new(4), carried: Owed::ZERO },
        ];
        let inputs = miner_inputs(&[work(3, 5), work(3, 7), work(5, 1)], &balances).unwrap();
        assert_eq!(inputs.len(), 2, "a zero balance with no work makes no line");
        let three = inputs.iter().find(|i| i.hotkey == hot(3)).unwrap();
        assert_eq!(three.balance_before, Owed::new(Units::new(9)));
        let line = three.models.first().unwrap();
        assert_eq!((line.requests, line.owed), (2, Owed::new(Units::new(12))));
        assert_eq!((line.tokens.prompt(), line.tokens.completion()), (200, 40));
    }

    fn launch_card() -> RateCard {
        use sn46_types::units::{PerToken, Rate};
        let rate = |prompt, cached, completion| PerToken { prompt, cached, completion };
        let costs = [
            (Provider::DeepInfra, Rate::new(rate(1_400, 40, 4_200)).unwrap()),
            (Provider::Engy, Rate::new(rate(600, 60, 2_400)).unwrap()),
        ];
        let price = Rate::new(rate(3_000, 54, 12_000)).unwrap();
        RateCard::cost_plus(RateVersion::new(1), Model::DeepSeekV41Flash, price, &costs).unwrap()
    }

    #[test]
    fn the_auditor_recomputes_every_owed_from_cost_and_speed() {
        let card = launch_card();
        // 100 prompt, 20 output at DeepInfra: 100 x 1_400 + 20 x 4_200 = 224_000 units of cost.
        let at = |provider, speed, owed| Work { provider, speed, ..work(3, owed) };
        let good = [
            at(Provider::DeepInfra, None, 246_400),
            at(Provider::DeepInfra, Some(SpeedStep::Half), 246_400),
            at(Provider::DeepInfra, Some(SpeedStep::One), 257_600),
            at(Provider::DeepInfra, Some(SpeedStep::OneAndAHalf), 268_800),
            // 100 x 600 + 20 x 2_400 = 108_000 at Engy, + 17.5%.
            at(Provider::Engy, Some(SpeedStep::OneAndAQuarter), 126_900),
        ];
        assert_eq!(owed_mismatch(&good, &[card]), None);
        // One unit more, the wrong provider's cost, the wrong step, or an unknown card: found.
        let mut bad = good;
        bad[2].owed = Owed::new(Units::new(257_601));
        assert_eq!(owed_mismatch(&bad, &[card]).map(|m| m.index), Some(2));
        let wrong_provider = [at(Provider::Engy, None, 246_400)];
        assert!(owed_mismatch(&wrong_provider, &[card]).is_some());
        let wrong_step = [at(Provider::DeepInfra, Some(SpeedStep::OneAndAHalf), 246_400)];
        assert!(owed_mismatch(&wrong_step, &[card]).is_some());
        let unknown = owed_mismatch(&good, &[]).unwrap();
        assert_eq!((unknown.index, unknown.recomputed), (0, None));
    }

    #[test]
    fn a_record_that_should_owe_and_says_zero_is_found_and_a_miner_cut_owes_zero() {
        let card = launch_card();
        let cut = Work { pays: false, ..work(3, 0) };
        assert_eq!(owed_mismatch(&[cut], &[card]), None, "a miner-side cut owes nothing");
        let paid_as_cut = Work { pays: false, ..work(3, 246_400) };
        assert!(owed_mismatch(&[paid_as_cut], &[card]).is_some());
        let found = owed_mismatch(&[work(3, 0)], &[card]).unwrap();
        assert_eq!(found.recomputed, Some(Owed::new(Units::new(246_400))));
        // Neither adds a line to the summary.
        assert!(miner_inputs(&[cut, work(3, 0)], &[]).unwrap().is_empty());
    }

    #[test]
    fn the_auditor_recomputes_a_reference_owed_from_the_rate_speed_and_expected_cache() {
        use sn46_types::units::{PerToken, Rate};
        let rate = |prompt, cached, completion| PerToken { prompt, cached, completion };
        let price = Rate::new(rate(3_000, 54, 12_000)).unwrap();
        let costs = [(Provider::DeepInfra, Rate::new(rate(1_400, 40, 4_200)).unwrap())];
        let reference = Rate::new(rate(1_500, 45, 7_100)).unwrap();
        let card = RateCard::reference(
            RateVersion::new(1),
            Model::DeepSeekV41Flash,
            price,
            reference,
            &costs,
        )
        .unwrap();
        // 100 prompt (60 expected warm), 20 output: (60 x 45 + 40 x 1_500 + 20 x 7_100) x 1.1.
        let at = |expected_cached, owed| Work { expected_cached, ..work(3, owed) };
        assert_eq!(owed_mismatch(&[at(60, 225_170)], &[card]), None);
        // The same owed with no expected cache recorded is found: the basis is all fresh.
        let found = owed_mismatch(&[at(0, 225_170)], &[card]).unwrap();
        assert_eq!(found.recomputed, Some(Owed::new(Units::new(321_200))));
    }

    #[test]
    fn a_miner_serving_four_models_gets_a_line_per_model_each_audited_on_its_own_card() {
        use sn46_types::units::{PerToken, Rate};
        let rate = |prompt, cached, completion| PerToken { prompt, cached, completion };
        let costs = [(Provider::Engy, Rate::new(rate(400, 40, 3_000)).unwrap())];
        // One reference card per model, versions unique across models (ADR 0028).
        let cards: Vec<RateCard> = Model::ALL
            .iter()
            .zip(1u32..)
            .map(|(model, n)| {
                let price = Rate::new(rate(3_000 * u64::from(n), 300, 30_000)).unwrap();
                let reference = Rate::new(rate(1_000 * u64::from(n), 100, 10_000)).unwrap();
                RateCard::reference(RateVersion::new(n), *model, price, reference, &costs).unwrap()
            })
            .collect();
        // 100 fresh prompt, 20 output, 10% bonus: (100 x 1_000 n + 20 x 10_000) x 1.1.
        let mut work: Vec<Work> = Model::ALL
            .iter()
            .zip(1u32..)
            .map(|(model, n)| Work {
                model: *model,
                rate: RateVersion::new(n),
                provider: Provider::Engy,
                ..work(3, 110_000 * u64::from(n) + 220_000)
            })
            .collect();
        work.reverse(); // the ledger's order is not the summary's
        assert_eq!(owed_mismatch(&work, &cards), None);
        let inputs = miner_inputs(&work, &[]).unwrap();
        let models: Vec<Model> = inputs[0].models.iter().map(|l| l.model).collect();
        assert_eq!(models, Model::ALL.to_vec(), "one line per model, in code order");
        // Kimi's work under GLM's version names no card of Kimi's: found, never priced as GLM.
        let crossed = [Work { rate: RateVersion::new(2), ..work[1] }]; // work is Qwen-first
        assert_eq!(crossed[0].model, Model::KimiK31Pro);
        assert_eq!(owed_mismatch(&crossed, &cards).map(|m| m.recomputed), Some(None));
    }

    #[test]
    fn the_cards_of_a_close_are_exactly_the_ones_its_work_cites() {
        use sn46_types::units::{PerToken, Rate};
        let card = |version, model| {
            let rate = PerToken { prompt: 3_000, cached: 54, completion: 12_000 };
            let version = RateVersion::new(version);
            RateCard::new(version, model, Rate::new(rate).unwrap(), Rate::new(rate).unwrap())
                .unwrap()
        };
        let cites = |rate, model| Work { rate: RateVersion::new(rate), model, ..work(3, 0) };
        let (deepseek, glm) = (Model::DeepSeekV41Flash, Model::Glm53Flash);
        let set = [cites(9, glm), cites(2, deepseek), cites(9, glm)];
        assert_eq!(cited_versions(&set), [RateVersion::new(2), RateVersion::new(9)]);
        let cards = vec![card(9, glm), card(2, deepseek)];
        let ordered = cited_cards(&set, cards.clone()).unwrap();
        assert_eq!(ordered, [card(2, deepseek), card(9, glm)], "ascending by version");
        let refused = |work: &[Work], cards: &[RateCard]| {
            let Err(EpochError::Corrupt(why)) = cited_cards(work, cards.to_vec()) else {
                panic!("not refused")
            };
            why
        };
        assert_eq!(refused(&set, &cards[..1]), "a cited rate card is not in the ledger");
        let crossed = [cites(9, deepseek)];
        assert_eq!(refused(&crossed, &cards[..1]), "a cited rate card is another model's");
        assert_eq!(refused(&set[1..2], &cards), "a rate card nothing cites was read");
        let twice = [card(2, deepseek), card(2, deepseek)];
        assert_eq!(refused(&set[1..2], &twice), "a rate card was read twice");
        // Carried balances alone cite nothing and need nothing.
        assert!(cited_versions(&[]).is_empty());
        assert_eq!(cited_cards(&[], Vec::new()), Ok(Vec::new()));
    }
}
