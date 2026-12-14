//! What an epoch close reads, shared by the signer (which builds a summary from it) and the
//! auditor (which rebuilds the summary from the same reads and checks the signer's against it).
//!
//! - [`store`]: the ledger's settled work between two watermarks, the balances the previous
//!   settlement carried, the rate cards, and the validator tables (watermarks, summaries, verdicts,
//!   payouts).
//! - [`feed`]: the work set in its one encoding, and the work hash a summary carries.
//! - [`inputs`]: settled work folded into the payout core's `MinerInput`s, pure.
//! - [`view`]: the chain at the close block as the payout core needs it: metagraph, pool, mode.
//! - [`rates`]: the one parser of rate files (the TOML control loads and the ledger keeps): the
//!   card, and control's cost figures beside it.
//! - [`close`]: all of the above for one close, gathered the same way by signer and auditor.
//!
//! The epoch key of the validator tables is the claim epoch's last block: one chain epoch, one
//! key, the same on every machine.
#![forbid(unsafe_code)]

pub mod close;
pub mod deploy;
pub mod feed;
pub mod inputs;
pub mod rates;
pub mod store;
pub mod view;

use sn46_types::ids::{Block, EpochId, Netuid, Network};

/// Why a close could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EpochError {
    #[error("ledger: {0}")]
    Ledger(String),
    #[error("chain: {0}")]
    Chain(#[from] sn46_chain::ClientError),
    #[error("a stored value is out of range: {0}")]
    Range(&'static str),
    #[error("a stored record does not parse: {0}")]
    Corrupt(&'static str),
    #[error("a close cites {cited} rate cards, more than one close may")]
    TooManyCards { cited: usize },
    #[error("rate file: {0}")]
    Rate(#[from] rates::RateFileError),
    #[error("the metagraph is not a snapshot of a chain: {0}")]
    Metagraph(#[from] sn46_payout::summary::MetagraphError),
    #[error("the previous epoch is not settled yet")]
    Unsettled,
    #[error("deployment file: {0}")]
    Deployment(String),
}

impl From<diesel::result::Error> for EpochError {
    fn from(e: diesel::result::Error) -> Self {
        Self::Ledger(e.to_string())
    }
}

/// The chain epoch that ended at `end` and started the block after `previous_end`.
pub fn epoch_between(
    network: Network,
    netuid: Netuid,
    previous_end: Block,
    end: Block,
) -> Option<EpochId> {
    debug_assert!(previous_end < end, "an epoch is at least one block long");
    let start = Block::new(previous_end.get().checked_add(1)?);
    EpochId::new(network, netuid, start, end)
}

/// The epoch right after `epoch`, `tempo` blocks long: the one whose end pays `epoch`'s work
/// (C4).
pub fn pay_epoch_of(epoch: EpochId, tempo: u16) -> Option<EpochId> {
    let start = epoch.end().get().checked_add(1)?;
    let end = epoch.end().get().checked_add(u64::from(tempo))?;
    let pay = EpochId::new(epoch.network(), epoch.netuid(), Block::new(start), Block::new(end))?;
    debug_assert!(pay.immediately_follows(&epoch));
    Some(pay)
}

/// The epoch key of the validator tables: the claim epoch's last block.
pub fn key_of(epoch: &EpochId) -> Result<i64, EpochError> {
    i64::try_from(epoch.end().get()).map_err(|_| EpochError::Range("epoch block"))
}
