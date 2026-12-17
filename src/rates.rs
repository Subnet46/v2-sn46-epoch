//! Rate files: the TOML control loads and the ledger keeps verbatim (`ledger.rate_cards.body`).
//! One parser for both sides, so they cannot disagree on what a file means. It gives both
//! projections of a file: the card (what the validator prices and audits with) and control's
//! figures beside it (what each provider costs, and what writing its prompt cache costs).
//!
//! Two readings. `Load` is control taking a new file: an unknown key or provider is a typing
//! mistake and refuses the file. `Stored` is anyone reading a file back from the ledger, where it
//! stays for ever: a key or a provider this build does not know (a later build's, or the dev
//! build's fake in a release validator) is skipped, since no record this build can read names it.

use std::collections::BTreeMap;

use sn46_types::ids::{Model, Provider, RateVersion};
use sn46_types::units::{
    MAX_TOKEN_UNITS, MinerSide, PerToken, Rate, RateCard, RateError, RateFileParts,
};

/// The largest rate file read: control refuses to load a larger one, since the ledger is
/// append-only and a card nobody can read back would fail every close that cites it.
pub const RATE_FILE_BYTES_MAX: usize = 64 * 1024;

/// How a rate file is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// A file being loaded: unknown keys and unknown providers refuse it.
    Load,
    /// A file the ledger holds: unknown keys and the rows of unknown providers are skipped.
    Stored,
}

/// Why a rate file was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RateFileError {
    #[error("{0} bytes, over the {max} a rate file may be", max = RATE_FILE_BYTES_MAX)]
    TooLarge(usize),
    #[error("not UTF-8")]
    NotUtf8,
    #[error("not TOML: {0}")]
    Toml(String),
    #[error("`{0}`: {1}")]
    Field(&'static str, String),
    #[error("no `{0}`")]
    Missing(&'static str),
    #[error("unknown key `{0}`")]
    UnknownKey(String),
    #[error("unknown provider `{0}`")]
    UnknownProvider(String),
    #[error("one end of the bonus band")]
    HalfBand,
    #[error(
        "the cache write cost of {} needs its provider cost and at most {max} units",
        .0.as_str(),
        max = MAX_TOKEN_UNITS
    )]
    CacheWrite(Provider),
    #[error("rate: {0}")]
    Rate(#[from] RateError),
    /// Only under [`Reading::Stored`]: every cost row of a card that pays by its costs names a
    /// provider this build does not know, so this build cannot say what the card pays. Refused by
    /// name, never read as a card with other costs.
    #[error("a card with a bonus band none of whose providers this build knows")]
    NoKnownCost,
}

/// A rate file, read and checked: the card, and control's figures beside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateFile {
    card: RateCard,
    provider_costs: Vec<(Provider, Rate<MinerSide>)>,
    cache_write: BTreeMap<Provider, u64>,
}

impl RateFile {
    /// The card: the posted price, and how it pays a miner.
    pub const fn card(&self) -> &RateCard {
        &self.card
    }
    /// What each provider costs per token, ascending by provider, one row each. On a posted or a
    /// reference card these are the house's on-us figures and the price gate's; owed reads them
    /// only on a cost-plus card, through the card itself.
    pub fn provider_costs(&self) -> &[(Provider, Rate<MinerSide>)] {
        &self.provider_costs
    }
    /// Per provider that charges for writing its prompt cache, what a written prompt token costs
    /// (units per token). Each names a provider with a cost row.
    pub const fn cache_write(&self) -> &BTreeMap<Provider, u64> {
        &self.cache_write
    }
}

/// The keys of a rate file, in the order they are taken.
const KEYS: [&str; 9] = [
    "version",
    "model",
    "price",
    "payout",
    "bonus_min",
    "bonus_max",
    "reference",
    "provider_costs",
    "cache_write",
];

/// The keys of a per-token table.
const PER_TOKEN_KEYS: [&str; 3] = ["prompt", "cached", "completion"];

/// Refuses a per-token table (`price`, a provider's cost row, ...) with a key that is not one of
/// its three: a load reads nothing it would then drop (a `cache_write` nested in a cost row).
fn only_per_token(value: Option<&toml::Value>, name: &str) -> Result<(), RateFileError> {
    let Some(toml::Value::Table(fields)) = value else { return Ok(()) };
    match fields.keys().find(|key| !PER_TOKEN_KEYS.contains(&key.as_str())) {
        Some(key) => Err(RateFileError::UnknownKey(format!("{name}.{key}"))),
        None => Ok(()),
    }
}

/// Under [`Reading::Load`], every per-token table of the file holds only its three keys.
fn only_known_fields(table: &toml::Table) -> Result<(), RateFileError> {
    for name in ["price", "payout", "reference"] {
        only_per_token(table.get(name), name)?;
    }
    let Some(toml::Value::Table(costs)) = table.get("provider_costs") else { return Ok(()) };
    costs.iter().try_for_each(|(provider, row)| {
        only_per_token(Some(row), &format!("provider_costs.{provider}"))
    })
}

/// Takes the key `name` out of `table`, read as a `T`.
fn take<T: serde::de::DeserializeOwned>(
    table: &mut toml::Table,
    name: &'static str,
) -> Result<Option<T>, RateFileError> {
    debug_assert!(KEYS.contains(&name), "a key of the format");
    let Some(value) = table.remove(name) else { return Ok(None) };
    value.try_into().map(Some).map_err(|e| RateFileError::Field(name, e.to_string()))
}

/// The rows of the per-provider table `name`, by provider. A row of a provider this build does
/// not know refuses the file when loading and is skipped, unread, when stored; the second value
/// counts those skipped.
fn rows<T: serde::de::DeserializeOwned>(
    table: &mut toml::Table,
    name: &'static str,
    reading: Reading,
) -> Result<(BTreeMap<Provider, T>, usize), RateFileError> {
    let named: toml::Table = take(table, name)?.unwrap_or_default();
    let mut known = BTreeMap::new();
    let mut skipped = 0usize;
    for (provider, value) in named {
        let Some(provider) = Provider::parse(&provider) else {
            if reading == Reading::Load {
                return Err(RateFileError::UnknownProvider(provider));
            }
            skipped = skipped.saturating_add(1);
            continue;
        };
        let row = value.try_into().map_err(|e| RateFileError::Field(name, e.to_string()))?;
        known.insert(provider, row);
    }
    debug_assert!(reading == Reading::Stored || skipped == 0, "a load skips nothing");
    Ok((known, skipped))
}

/// Parses and checks one rate file.
pub fn parse_rate_file(body: &[u8], reading: Reading) -> Result<RateFile, RateFileError> {
    if body.len() > RATE_FILE_BYTES_MAX {
        return Err(RateFileError::TooLarge(body.len()));
    }
    let text = std::str::from_utf8(body).map_err(|_| RateFileError::NotUtf8)?;
    let mut table: toml::Table =
        toml::from_str(text).map_err(|e| RateFileError::Toml(e.to_string()))?;
    if reading == Reading::Load {
        only_known_fields(&table)?;
    }
    let version: u32 = take(&mut table, "version")?.ok_or(RateFileError::Missing("version"))?;
    let model: Model = take(&mut table, "model")?.ok_or(RateFileError::Missing("model"))?;
    let price: PerToken = take(&mut table, "price")?.ok_or(RateFileError::Missing("price"))?;
    let payout: Option<PerToken> = take(&mut table, "payout")?;
    let bonus = match (take(&mut table, "bonus_min")?, take(&mut table, "bonus_max")?) {
        (None, None) => None,
        (Some(min), Some(max)) => Some((min, max)),
        _ => return Err(RateFileError::HalfBand),
    };
    let reference: Option<PerToken> = take(&mut table, "reference")?;
    let (costs, skipped) = rows::<PerToken>(&mut table, "provider_costs", reading)?;
    let (cache_write, _) = rows::<u64>(&mut table, "cache_write", reading)?;
    if reading == Reading::Load
        && let Some(key) = table.keys().next()
    {
        return Err(RateFileError::UnknownKey(key.clone()));
    }
    for (provider, cost) in &cache_write {
        if !costs.contains_key(provider) || *cost > MAX_TOKEN_UNITS {
            return Err(RateFileError::CacheWrite(*provider));
        }
    }
    if bonus.is_some() && costs.is_empty() && skipped > 0 {
        return Err(RateFileError::NoKnownCost);
    }
    let listed: Vec<(Provider, PerToken)> = costs.into_iter().collect();
    let card = RateCard::from_file(RateFileParts {
        version: RateVersion::new(version),
        model,
        price,
        payout,
        bonus,
        reference,
        costs: &listed,
    })?;
    let provider_costs = listed
        .into_iter()
        .map(|(provider, cost)| Ok((provider, Rate::new(cost)?)))
        .collect::<Result<Vec<_>, RateError>>()?;
    debug_assert_eq!(card.version().get(), version);
    debug_assert!(provider_costs.is_sorted_by(|a, b| a.0 < b.0), "one row per provider");
    Ok(RateFile { card, provider_costs, cache_write })
}

#[cfg(test)]
mod tests {
    use sn46_types::units::Payout;

    use super::*;

    const DEV_RATES: &str = r#"
version = 1
model = "deepseek-ai/DeepSeek-V4.1-Flash-1017"
price = { prompt = 3300, cached = 66, completion = 13200 }
payout = { prompt = 3000, cached = 60, completion = 12000 }

[provider_costs]
deepinfra = { prompt = 2700, cached = 54, completion = 10800 }
"#;

    /// The launch costs with the 10-20% band (`campaigns/v2-prod-20261202/rates-launch.toml`).
    const COST_PLUS: &str = r#"
version = 2
model = "deepseek-ai/DeepSeek-V4.1-Flash-1017"
price = { prompt = 3000, cached = 54, completion = 12000 }
bonus_min = 10
bonus_max = 20

[provider_costs]
deepinfra = { prompt = 1400, cached = 40, completion = 4200 }
redpill = { prompt = 3000, cached = 60, completion = 12000 }
"#;

    /// A provider no build knows, as a later build's provider looks to this one.
    const UNKNOWN_ROW: &str = "acme = { prompt = 1, cached = 1, completion = 1 }\n";

    fn stored(text: &str) -> Result<RateFile, RateFileError> {
        parse_rate_file(text.as_bytes(), Reading::Stored)
    }

    fn load(text: &str) -> Result<RateFile, RateFileError> {
        parse_rate_file(text.as_bytes(), Reading::Load)
    }

    #[test]
    fn a_cost_plus_file_reads_back_with_its_costs() {
        let file = stored(COST_PLUS).unwrap();
        let Payout::CostPlus(costs) = file.card().payout() else { panic!("not cost-plus") };
        assert_eq!(costs.get(Provider::RedPill).map(|c| c.completion()), Some(12_000));
        assert_eq!(costs.get(Provider::Engy), None);
        let other_band = COST_PLUS.replace("bonus_max = 20", "bonus_max = 30");
        assert_eq!(stored(&other_band), Err(RateFileError::Rate(RateError::BonusBand)));
        let half_band = COST_PLUS.replace("bonus_max = 20", "");
        assert_eq!(stored(&half_band), Err(RateFileError::HalfBand));
        let both = COST_PLUS.replace(
            "bonus_min = 10",
            "bonus_min = 10\npayout = { prompt = 1, cached = 1, completion = 1 }",
        );
        assert_eq!(stored(&both), Err(RateFileError::Rate(RateError::PayoutForm)));
    }

    #[test]
    fn a_reference_file_reads_back_with_its_rate_and_costs() {
        let text = COST_PLUS.replace(
            "bonus_max = 20",
            "bonus_max = 20\nreference = { prompt = 1500, cached = 45, completion = 7100 }",
        );
        let file = stored(&text).unwrap();
        let Payout::Reference { rate, costs } = file.card().payout() else {
            panic!("not a reference")
        };
        assert_eq!((rate.prompt(), rate.cached(), rate.completion()), (1_500, 45, 7_100));
        assert_eq!(costs.get(Provider::DeepInfra).map(|c| c.prompt()), Some(1_400));
        // With the largest bonus, 2,600 x 1.2 is above the price of 3,000: refused.
        let dear = text.replace("prompt = 1500", "prompt = 2600");
        assert_eq!(stored(&dear), Err(RateFileError::Rate(RateError::ReferenceAbovePrice)));
    }

    #[test]
    fn a_rate_file_as_control_loads_it_reads_back_as_its_card() {
        let file = stored(DEV_RATES).unwrap();
        assert_eq!(file.card().version().get(), 1);
        assert_eq!(file.card().model(), Model::DeepSeekV41Flash);
        assert_eq!(stored("version = 1"), Err(RateFileError::Missing("model")));
        let padded = vec![b' '; RATE_FILE_BYTES_MAX + 1];
        for reading in [Reading::Load, Reading::Stored] {
            let refused = parse_rate_file(&padded, reading);
            assert_eq!(refused, Err(RateFileError::TooLarge(RATE_FILE_BYTES_MAX + 1)));
            assert!(parse_rate_file(&padded[1..], reading).is_err(), "at the limit: read, no file");
            assert_eq!(parse_rate_file(b"\xff", reading), Err(RateFileError::NotUtf8));
        }
    }

    #[test]
    fn both_projections_come_from_one_read() {
        let text = format!("{COST_PLUS}\n[cache_write]\ndeepinfra = 1750\n");
        let file = load(&text).unwrap();
        let costs: Vec<Provider> = file.provider_costs().iter().map(|(p, _)| *p).collect();
        assert_eq!(costs, [Provider::DeepInfra, Provider::RedPill], "ascending by provider");
        assert_eq!(file.provider_costs()[0].1.cached(), 40);
        assert_eq!(file.cache_write().get(&Provider::DeepInfra), Some(&1_750));
        assert_eq!(stored(&text), Ok(file), "a file that loads is stored and reads the same");
        // A posted card keeps control's cost rows beside it; its payout never reads them.
        let posted = load(DEV_RATES).unwrap();
        assert!(matches!(posted.card().payout(), Payout::Posted(_)));
        assert_eq!(posted.provider_costs().len(), 1);
        // A cache write cost needs its provider's cost row and a possible price, both readings.
        let orphan = format!("{COST_PLUS}\n[cache_write]\nengy = 5\n");
        let dear = format!("{COST_PLUS}\n[cache_write]\ndeepinfra = {}\n", MAX_TOKEN_UNITS + 1);
        for refused in [&orphan, &dear] {
            assert!(matches!(load(refused), Err(RateFileError::CacheWrite(_))));
            assert!(matches!(stored(refused), Err(RateFileError::CacheWrite(_))));
        }
        // A cost row that is no rate refuses even a posted card: control's figures are checked.
        let surcharge = DEV_RATES.replace("cached = 54", "cached = 2701");
        assert_eq!(load(&surcharge), Err(RateFileError::Rate(RateError::CachedSurcharge)));
        assert_eq!(stored(&surcharge), Err(RateFileError::Rate(RateError::CachedSurcharge)));
    }

    #[test]
    fn stored_reading_skips_an_unknown_provider() {
        let text = format!("{COST_PLUS}{UNKNOWN_ROW}\n[cache_write]\nacme = 7\n");
        let file = stored(&text).unwrap();
        assert_eq!(Ok(&file), stored(COST_PLUS).as_ref(), "as if the rows were not there");
        assert_eq!(file.provider_costs().len(), 2);
        assert!(file.cache_write().is_empty());
        // Its row is skipped unread: a later build's row may hold what this one cannot parse.
        let odd = format!("{COST_PLUS}acme = \"per request\"\n");
        assert_eq!(stored(&odd), stored(COST_PLUS));
        assert_eq!(load(&text), Err(RateFileError::UnknownProvider("acme".into())));
        let write_only = format!("{COST_PLUS}\n[cache_write]\nacme = 7\n");
        assert_eq!(load(&write_only), Err(RateFileError::UnknownProvider("acme".into())));
        // The dev build's fake provider is unknown to this (release) build.
        assert_eq!(Provider::parse("fake"), None);
    }

    #[test]
    fn a_stored_card_with_no_cost_this_build_knows_is_refused_by_name() {
        let only_unknown = COST_PLUS
            .replace("deepinfra = { prompt = 1400, cached = 40, completion = 4200 }\n", "")
            .replace("redpill = { prompt = 3000, cached = 60, completion = 12000 }\n", "");
        let only_unknown = format!("{only_unknown}{UNKNOWN_ROW}");
        assert_eq!(stored(&only_unknown), Err(RateFileError::NoKnownCost));
        let reference = only_unknown.replace(
            "bonus_max = 20",
            "bonus_max = 20\nreference = { prompt = 1500, cached = 45, completion = 7100 }",
        );
        assert_eq!(stored(&reference), Err(RateFileError::NoKnownCost));
        // A posted card pays one rate whatever the provider: it reads without any known cost.
        let posted = format!("{}{UNKNOWN_ROW}", DEV_RATES.replace("deepinfra = {", "acme2 = {"));
        let file = stored(&posted).unwrap();
        assert!(file.provider_costs().is_empty());
        // A band with no cost rows at all was never a card, in either reading.
        let none = only_unknown.replace(UNKNOWN_ROW, "");
        assert_eq!(stored(&none), Err(RateFileError::Rate(RateError::NoCosts)));
        assert_eq!(load(&none), Err(RateFileError::Rate(RateError::NoCosts)));
    }

    #[test]
    fn load_reading_refuses_an_unknown_key() {
        let extra = format!("extra = 1\n{COST_PLUS}");
        assert_eq!(load(&extra), Err(RateFileError::UnknownKey("extra".into())));
        assert_eq!(stored(&extra), stored(COST_PLUS), "a later build's key is skipped");
        let table = format!("{COST_PLUS}\n[notes]\nwhy = \"a glide\"\n");
        assert_eq!(load(&table), Err(RateFileError::UnknownKey("notes".into())));
        assert_eq!(stored(&table), stored(COST_PLUS));
        // A known key of the wrong shape is refused by both: it is ours and it is wrong.
        let version = COST_PLUS.replace("version = 2", "version = \"two\"");
        assert!(matches!(load(&version), Err(RateFileError::Field("version", _))));
        assert!(matches!(stored(&version), Err(RateFileError::Field("version", _))));
        let negative = COST_PLUS.replace("version = 2", "version = -2");
        assert!(matches!(stored(&negative), Err(RateFileError::Field("version", _))));
        let twice = format!("version = 3\n{COST_PLUS}");
        assert!(matches!(load(&twice), Err(RateFileError::Toml(_))), "a key stated twice");
    }

    #[test]
    fn load_reading_refuses_an_unknown_key_inside_a_per_token_table() {
        // A write cost put inside the cost row, where it would be read and dropped.
        let nested =
            COST_PLUS.replace("completion = 4200 }", "completion = 4200, cache_write = 9 }");
        assert_ne!(nested, COST_PLUS);
        let Err(RateFileError::UnknownKey(key)) = load(&nested) else { panic!("loaded") };
        assert!(key.starts_with("provider_costs.") && key.ends_with(".cache_write"), "{key}");
        assert_eq!(stored(&nested), stored(COST_PLUS), "a stored file is read as it was loaded");
        let price = COST_PLUS.replacen("price = { ", "price = { reasoning = 1, ", 1);
        assert_ne!(price, COST_PLUS);
        assert_eq!(load(&price), Err(RateFileError::UnknownKey("price.reasoning".into())));
        assert_eq!(stored(&price), stored(COST_PLUS));
    }

    /// The parser names providers by `Provider::parse`; control's old parser named them through
    /// serde. Both must take exactly the same names.
    #[test]
    fn providers_are_named_as_serde_names_them() {
        for provider in Provider::ALL {
            let quoted = format!("\"{}\"", provider.as_str());
            let named: Provider = toml::from_str::<toml::Table>(&format!("p = {quoted}"))
                .unwrap()
                .remove("p")
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(named, provider);
            assert_eq!(Provider::parse(provider.as_str()), Some(provider));
        }
        assert_eq!(Provider::parse("DeepInfra"), None, "names are lower case");
    }
}
