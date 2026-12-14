//! Everything one close is built from, gathered the same way by the signer and the auditor.

use sn46_chain::ChainClient;
use sn46_payout::summary::{Context, MinerInput};
use sn46_types::epoch::Watermarks;
use sn46_types::ids::{EpochId, Hotkey, Netuid, Network, Uid};
use sn46_types::units::RateCard;

use crate::inputs::{Work, cited_cards, cited_versions, miner_inputs};
use crate::store::Store;
use crate::view::{ChainView, PoolPrice, chain_view};
use crate::{EpochError, key_of, pay_epoch_of};

/// Where and how the validator pays: fixed per deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochConfig {
    pub network: Network,
    pub netuid: Netuid,
    /// The UID the burn share goes to: one the owner's coldkey holds (checked at every close).
    pub burn_uid: Uid,
    /// Our validator hotkey: whose reveal decides which epoch paid a mode A row.
    pub validator: Hotkey,
}

/// Which close to gather: the claim epoch, its ledger watermark and the price of its pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closing {
    pub claim: EpochId,
    /// The ledger watermark recorded for the claim epoch: its work runs up to here.
    pub to_seq: u64,
    pub price: PoolPrice,
}

/// The facts of one close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseFacts {
    pub key: i64,
    pub claim: EpochId,
    pub pay: EpochId,
    pub view: ChainView,
    pub watermarks: Watermarks,
    /// The previous summary's hash, all zero for the first.
    pub previous: [u8; 32],
    /// The previous summary's epoch key, if any.
    pub previous_key: Option<i64>,
    pub burn_uid: Uid,
    pub rates: Vec<RateCard>,
    pub miners: Vec<MinerInput>,
    /// The settlements the miners' lines were summed from, in journal order: the auditor
    /// recomputes each one's owed from its card (`inputs::owed_mismatch`).
    pub work: Vec<Work>,
}

impl CloseFacts {
    /// The payout core's context for these facts. No top-ups: they stay off (PLAN, P3).
    pub fn context(&self) -> Context<'_> {
        Context {
            epoch: self.claim,
            pay_epoch: self.pay,
            mode: self.view.mode,
            watermarks: self.watermarks,
            // No work set is recorded for an epoch yet (ADR 0026): no work hash.
            work: None,
            top_ups: &[],
            previous: self.previous,
            pool: self.view.pool,
            burn_uid: self.burn_uid,
            metagraph: &self.view.metagraph,
            rates: &self.rates,
        }
    }
}

/// Gathers the facts of the close of `claim`, whose work runs up to the ledger watermark
/// `to_seq` (recorded for it). Refuses while the previous summary is not settled: its carried
/// balances are this close's starting point.
pub async fn gather<C: ChainClient>(
    store: &Store,
    chain: &C,
    config: &EpochConfig,
    closing: Closing,
) -> Result<CloseFacts, EpochError> {
    let Closing { claim, to_seq, price } = closing;
    let key = key_of(&claim)?;
    let earlier = store.summary_before(key).await?;
    // The lower bound is where the last completed summary ended, never an orphan watermark a
    // failed close left behind: that close's work is still unclaimed (signer Codex pass 1).
    let from_seq = match &earlier {
        Some(summary) => store
            .watermark_at(summary.key)
            .await?
            .ok_or(EpochError::Corrupt("a stored summary without its watermark"))?,
        None => 0,
    };
    let watermarks =
        Watermarks::new(from_seq, to_seq).ok_or(EpochError::Corrupt("watermarks run backwards"))?;
    let balances = match &earlier {
        // A summary with no lines carries nothing and stores no payout lines when settled.
        Some(summary) if !has_lines(&summary.bytes)? => Vec::new(),
        Some(summary) if !store.settled(summary.key).await? => return Err(EpochError::Unsettled),
        Some(summary) => store.balances_after(summary.key).await?,
        None => Vec::new(),
    };
    let work = store.work(from_seq, to_seq).await?;
    let miners = miner_inputs(&work, &balances)?;
    let view = chain_view(chain, config.netuid, claim.end(), price).await?;
    let pay = pay_epoch_of(claim, view.tempo).ok_or(EpochError::Range("pay epoch"))?;
    // Only the cards this range's work cites: a rebuilt old close reads its own, a close of
    // carried balances alone reads none.
    let cards = store.rate_cards_cited(&cited_versions(&work)).await?;
    let facts = CloseFacts {
        key,
        claim,
        pay,
        view,
        watermarks,
        previous: earlier.as_ref().map_or([0; 32], |s| s.hash),
        previous_key: earlier.map(|s| s.key),
        burn_uid: config.burn_uid,
        rates: cited_cards(&work, cards)?,
        miners,
        work,
    };
    debug_assert!(facts.pay.immediately_follows(&facts.claim), "work of N is paid in N+1 (C4)");
    Ok(facts)
}

fn has_lines(bytes: &[u8]) -> Result<bool, EpochError> {
    let summary = sn46_types::epoch::EpochSummary::parse(bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    Ok(!summary.miners.is_empty())
}
