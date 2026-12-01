//! Rate cards as the ledger keeps them: the TOML rate file control loaded, verbatim
//! (`ledger.rate_cards.body`). Provider costs are control's business and are ignored here.

use serde::Deserialize;
use sn46_types::ids::{Model, RateVersion};
use sn46_types::units::{PerToken, Rate, RateCard};

use crate::EpochError;

/// The largest rate file read.
pub const RATE_FILE_BYTES_MAX: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
struct RateFile {
    version: u32,
    model: Model,
    price: PerToken,
    payout: PerToken,
    /// Control's on-us costs per provider: not needed to price what miners are owed.
    #[serde(default)]
    #[allow(dead_code, reason = "parsed so a rate file with costs is accepted, never read")]
    provider_costs: toml::Table,
}

/// Parses one stored rate file into its card.
pub fn parse_rate_file(body: &[u8]) -> Result<RateCard, EpochError> {
    if body.len() > RATE_FILE_BYTES_MAX {
        return Err(EpochError::Rate("larger than a rate file may be".into()));
    }
    let text = std::str::from_utf8(body).map_err(|_| EpochError::Rate("not UTF-8".into()))?;
    let file: RateFile = toml::from_str(text).map_err(|e| EpochError::Rate(e.to_string()))?;
    let bad = |e: sn46_types::units::RateError| EpochError::Rate(e.to_string());
    let card = RateCard::new(
        RateVersion::new(file.version),
        file.model,
        Rate::new(file.price).map_err(bad)?,
        Rate::new(file.payout).map_err(bad)?,
    )
    .map_err(bad)?;
    debug_assert_eq!(card.version().get(), file.version);
    Ok(card)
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

    #[test]
    fn a_rate_file_as_control_loads_it_reads_back_as_its_card() {
        let card = parse_rate_file(DEV_RATES.as_bytes()).unwrap();
        assert_eq!(card.version().get(), 1);
        assert_eq!(card.model(), Model::DeepSeekV41Flash);
        assert!(parse_rate_file(b"version = 1").is_err());
        assert!(parse_rate_file(&vec![b' '; RATE_FILE_BYTES_MAX + 1]).is_err());
    }
}
