//! Rate cards as the ledger keeps them: the TOML rate file control loaded, verbatim
//! (`ledger.rate_cards.body`), read through the same `RateCard::from_file` control uses. A posted
//! card's provider costs are control's on-us figures and are not read; a cost-plus card's are
//! what its miners are owed from (ADR 0003 addendum).

use serde::Deserialize;
use sn46_types::ids::{Model, Provider, RateVersion};
use sn46_types::units::{PerToken, RateCard, RateFileParts};

use crate::EpochError;

/// The largest rate file read.
pub const RATE_FILE_BYTES_MAX: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
struct RateFile {
    version: u32,
    model: Model,
    price: PerToken,
    payout: Option<PerToken>,
    bonus_min: Option<u64>,
    bonus_max: Option<u64>,
    /// The reference rate of a reference card (ADR 0027).
    reference: Option<PerToken>,
    #[serde(default)]
    provider_costs: toml::Table,
}

/// Parses one stored rate file into its card.
pub fn parse_rate_file(body: &[u8]) -> Result<RateCard, EpochError> {
    if body.len() > RATE_FILE_BYTES_MAX {
        return Err(EpochError::Rate("larger than a rate file may be".into()));
    }
    let text = std::str::from_utf8(body).map_err(|_| EpochError::Rate("not UTF-8".into()))?;
    let file: RateFile = toml::from_str(text).map_err(|e| EpochError::Rate(e.to_string()))?;
    let bonus = match (file.bonus_min, file.bonus_max) {
        (None, None) => None,
        (Some(min), Some(max)) => Some((min, max)),
        _ => return Err(EpochError::Rate("one end of the bonus band".into())),
    };
    let costs = if bonus.is_some() { costs_of(file.provider_costs)? } else { Vec::new() };
    let card = RateCard::from_file(RateFileParts {
        version: RateVersion::new(file.version),
        model: file.model,
        price: file.price,
        payout: file.payout,
        bonus,
        reference: file.reference,
        costs: &costs,
    })
    .map_err(|e| EpochError::Rate(e.to_string()))?;
    debug_assert_eq!(card.version().get(), file.version);
    Ok(card)
}

/// The cost rows of providers this build knows. A row for a provider it does not know (the dev
/// build's fake, in a release validator) is skipped: no record this build can read names it.
fn costs_of(table: toml::Table) -> Result<Vec<(Provider, PerToken)>, EpochError> {
    let mut costs = Vec::with_capacity(table.len());
    for (name, value) in table {
        let Some(provider) = Provider::parse(&name) else { continue };
        let cost = PerToken::deserialize(value).map_err(|e| EpochError::Rate(e.to_string()))?;
        costs.push((provider, cost));
    }
    debug_assert!(costs.len() <= sn46_types::units::COST_ROWS);
    Ok(costs)
}

#[cfg(test)]
mod tests {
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
fake = { prompt = 1, cached = 1, completion = 1 }
"#;

    #[test]
    fn a_cost_plus_file_reads_back_with_its_costs() {
        use sn46_types::units::Payout;
        let card = parse_rate_file(COST_PLUS.as_bytes()).unwrap();
        let Payout::CostPlus(costs) = card.payout() else { panic!("not cost-plus") };
        assert_eq!(costs.get(Provider::RedPill).map(|c| c.completion()), Some(12_000));
        assert_eq!(costs.get(Provider::Engy), None);
        let other_band = COST_PLUS.replace("bonus_max = 20", "bonus_max = 30");
        assert!(parse_rate_file(other_band.as_bytes()).is_err());
        let half_band = COST_PLUS.replace("bonus_max = 20", "");
        assert!(parse_rate_file(half_band.as_bytes()).is_err());
        let both = format!("{COST_PLUS}").replace(
            "bonus_min = 10",
            "bonus_min = 10\npayout = { prompt = 1, cached = 1, completion = 1 }",
        );
        assert!(parse_rate_file(both.as_bytes()).is_err());
    }

    #[test]
    fn a_reference_file_reads_back_with_its_rate_and_costs() {
        use sn46_types::units::Payout;
        let text = COST_PLUS.replace(
            "bonus_max = 20",
            "bonus_max = 20\nreference = { prompt = 1500, cached = 45, completion = 7100 }",
        );
        let card = parse_rate_file(text.as_bytes()).unwrap();
        let Payout::Reference { rate, costs } = card.payout() else { panic!("not a reference") };
        assert_eq!((rate.prompt(), rate.cached(), rate.completion()), (1_500, 45, 7_100));
        assert_eq!(costs.get(Provider::DeepInfra).map(|c| c.prompt()), Some(1_400));
        // With the largest bonus, 2,600 x 1.2 is above the price of 3,000: refused.
        let dear = text.replace("prompt = 1500", "prompt = 2600");
        assert!(parse_rate_file(dear.as_bytes()).is_err());
    }

    #[test]
    fn a_rate_file_as_control_loads_it_reads_back_as_its_card() {
        let card = parse_rate_file(DEV_RATES.as_bytes()).unwrap();
        assert_eq!(card.version().get(), 1);
        assert_eq!(card.model(), Model::DeepSeekV41Flash);
        assert!(parse_rate_file(b"version = 1").is_err());
        assert!(parse_rate_file(&vec![b' '; RATE_FILE_BYTES_MAX + 1]).is_err());
    }
}
