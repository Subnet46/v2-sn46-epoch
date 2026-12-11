//! The deployment file every validator process reads (one per process: each has its own ledger
//! role and its own keys). No provider, endpoint or pricing setting lives here beyond where the
//! TAO/USD quote the pool is valued at comes from.
//!
//! ```toml
//! ledger_url = "postgres://sn46_validator@127.0.0.1:55432/sn46"
//! chain_url = "ws://127.0.0.1:9944"
//! network = "local"            # finney | test | local
//! netuid = 7
//! burn_uid = 0
//! tao_price_url = "https://api.coingecko.com/api/v3/simple/price?ids=bittensor&vs_currencies=usd"
//! tao_usd_fallback_cents = 15000  # optional: the quote until the first fetch succeeds
//! validator_hotkey = "5..."    # ss58: our validator hotkey, whose row pays
//! signer_public_key = "<64 hex>"   # ed25519 key that signs summaries
//! auditor_public_key = "<64 hex>"  # ed25519 key that signs verdicts
//! key_file = "/etc/sn46/signer.key" # this process's ed25519 seed, 64 hex
//! hotkey_uri_file = "/etc/sn46/hotkey.uri" # signer and watchdog: the validator hotkey
//! audit_bin = "/usr/local/bin/sn46-audit"  # signer: the auditor it runs
//! audit_config = "/etc/sn46/audit.toml"    # signer: the auditor's own file
//! chain_checks = "strict"      # default; "localnet" only on a test chain, dev builds
//! ```

use serde::Deserialize;
use sn46_types::ids::{Hotkey, Netuid, Network, Uid};

use crate::EpochError;
use crate::close::EpochConfig;

/// The largest deployment file read.
pub const DEPLOY_FILE_BYTES_MAX: usize = 16 * 1024;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub ledger_url: String,
    pub chain_url: String,
    /// An archive node for chain reads older than the main node keeps (finney's entrypoint
    /// prunes state after ~256 blocks; a restart or a late settlement needs older blocks).
    #[serde(default)]
    pub archive_url: Option<String>,
    pub network: String,
    pub netuid: u16,
    pub burn_uid: u16,
    /// Where the TAO/USD quote comes from (CoinGecko's simple price shape); the default is
    /// CoinGecko's own. The pool is valued at the chain's moving alpha price times this quote.
    #[serde(default)]
    pub tao_price_url: Option<String>,
    /// The quote, in cents, the signer uses until its first fetch succeeds. None: a close with
    /// no quote yet fails, and the burn row goes out.
    #[serde(default)]
    pub tao_usd_fallback_cents: Option<u64>,
    pub validator_hotkey: String,
    pub signer_public_key: String,
    pub auditor_public_key: String,
    pub key_file: String,
    #[serde(default)]
    pub hotkey_uri_file: Option<String>,
    #[serde(default)]
    pub audit_bin: Option<String>,
    #[serde(default)]
    pub audit_config: Option<String>,
    /// `strict` (the default) or `localnet` (dev builds, test chains only): see
    /// `sn46_chain::ChainChecks`.
    #[serde(default)]
    pub chain_checks: Option<String>,
    /// Where the primary writes its phase after every tick, for the updater (ADR 0024): it
    /// switches binaries only while the signer is idle, and judges health from this file.
    #[serde(default)]
    pub state_file: Option<String>,
}

impl Deployment {
    /// The chain client's metadata checks this deployment asks for; refuses an unknown name.
    pub fn chain_checks(&self) -> Result<sn46_chain::ChainChecks, EpochError> {
        sn46_chain::ChainChecks::parse(self.chain_checks.as_deref())
            .ok_or(EpochError::Range("chain_checks: strict or localnet"))
    }

    pub fn parse(text: &str) -> Result<Self, EpochError> {
        if text.len() > DEPLOY_FILE_BYTES_MAX {
            return Err(EpochError::Range("deployment file size"));
        }
        toml::from_str(text).map_err(|e| EpochError::Rate(format!("deployment file: {e}")))
    }

    pub fn epoch_config(&self) -> Result<EpochConfig, EpochError> {
        let network = match self.network.as_str() {
            "finney" => Network::Finney,
            "test" => Network::Test,
            "local" => Network::Local,
            _ => return Err(EpochError::Range("network")),
        };
        if self.tao_usd_fallback_cents == Some(0) {
            return Err(EpochError::Range("tao_usd_fallback_cents"));
        }
        Ok(EpochConfig {
            network,
            netuid: Netuid::new(self.netuid),
            burn_uid: Uid::new(self.burn_uid),
            validator: self
                .validator_hotkey
                .parse::<Hotkey>()
                .map_err(|_| EpochError::Range("validator_hotkey: an ss58 address"))?,
        })
    }
}

/// 32 bytes from 64 hex digits (surrounding whitespace ignored).
pub fn hex32(text: &str) -> Result<[u8; 32], EpochError> {
    let text = text.trim();
    if text.len() != 64 || !text.is_ascii() {
        return Err(EpochError::Range("not 64 hex digits"));
    }
    let mut out = [0u8; 32];
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (byte, pair) in out.iter_mut().zip(pairs) {
        let pair = std::str::from_utf8(pair).map_err(|_| EpochError::Range("hex"))?;
        *byte = u8::from_str_radix(pair, 16).map_err(|_| EpochError::Range("hex"))?;
    }
    Ok(out)
}

/// 64 hex digits for 32 bytes.
pub fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(bytes.len().saturating_mul(2)), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deployment_file_parses_and_keys_round_trip_through_hex() {
        let text = r#"
ledger_url = "postgres://x"
chain_url = "ws://127.0.0.1:9944"
network = "local"
netuid = 7
burn_uid = 0
validator_hotkey = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"
signer_public_key = "00"
auditor_public_key = "00"
key_file = "/k"
"#;
        let d = Deployment::parse(text).unwrap();
        assert_eq!(d.epoch_config().unwrap().netuid, Netuid::new(7));
        assert!(Deployment::parse(&format!("{text}\nprovider_url = \"x\"")).is_err());
        let stale = format!("{text}\nunits_per_alpha = 1000");
        assert!(Deployment::parse(&stale).is_err(), "the fixed price is gone, not ignored");
        let zero = format!("{text}\ntao_usd_fallback_cents = 0");
        assert!(Deployment::parse(&zero).unwrap().epoch_config().is_err());
        let key = [0xab; 32];
        assert_eq!(hex32(&to_hex(&key)).unwrap(), key);
        assert!(hex32("zz").is_err());
    }
}
