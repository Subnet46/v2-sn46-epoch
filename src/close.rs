//! Everything one close is built from, gathered the same way by the signer and the auditor.

use sn46_chain::ChainClient;
use sn46_payout::summary::{Context, MinerInput};
use sn46_types::epoch::{EpochSummary, Watermarks};
use sn46_types::ids::{EpochId, Hotkey, Netuid, Network, Uid};
use sn46_types::units::RateCard;

use crate::feed::work_hash;
use crate::inputs::{Work, cited_cards, cited_versions, miner_inputs};
use crate::source::{Earlier, EpochSource, Predecessor, Watermark};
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
    /// The watermark recorded for the claim epoch: its work runs up to here.
    pub watermark: Watermark,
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
    /// The summary this close follows, with its settlement: this validator's own, or the
    /// reference validator's checkpoint. `None` for the first close of a ledger.
    pub earlier: Option<Earlier>,
    /// SHA-256 of `work`'s one encoding (`feed::work_hash`), which the summary carries; `None`
    /// when no work set is recorded for the epoch.
    pub work_hash: Option<[u8; 32]>,
    pub burn_uid: Uid,
    /// The rate cards `work` cites, ascending by version, and no others.
    pub rates: Vec<RateCard>,
    pub miners: Vec<MinerInput>,
    /// The settlements the miners' lines were summed from, in journal order: the auditor
    /// recomputes each one's owed from its card (`inputs::owed_mismatch`).
    pub work: Vec<Work>,
}

impl CloseFacts {
    /// How the summary of this close names the one it follows: what its `StoredSummary` holds.
    pub fn predecessor(&self) -> Option<Predecessor> {
        self.earlier.as_ref().map(Earlier::predecessor)
    }

    /// The payout core's context for these facts. No top-ups: they stay off (PLAN, P3).
    pub fn context(&self) -> Context<'_> {
        Context {
            epoch: self.claim,
            pay_epoch: self.pay,
            mode: self.view.mode,
            watermarks: self.watermarks,
            work: self.work_hash,
            top_ups: &[],
            // The previous summary's hash, all zero for the first.
            previous: self.earlier.as_ref().map_or([0; 32], |earlier| earlier.summary.hash),
            pool: self.view.pool,
            burn_uid: self.burn_uid,
            metagraph: &self.view.metagraph,
            rates: &self.rates,
        }
    }
}

/// Gathers the facts of the close of `claim`, whose work runs up to its recorded watermark. It
/// starts where the summary before it ended ([`EpochSource::start`]), never at an orphan
/// watermark a failed close left behind: that close's work is still unclaimed (signer Codex pass
/// 1). Refuses while that summary is not settled: its carried balances are this close's starting
/// point.
pub async fn gather<S: EpochSource, C: ChainClient>(
    source: &S,
    chain: &C,
    config: &EpochConfig,
    closing: Closing,
) -> Result<CloseFacts, EpochError> {
    let Closing { claim, watermark, price } = closing;
    let key = key_of(&claim)?;
    let earlier = source.start(key).await?;
    let (from_seq, balances) = match &earlier {
        Some(earlier) => (earlier.to_seq, earlier.balances()?),
        None => (0, Vec::new()),
    };
    let watermarks = Watermarks::new(from_seq, watermark.to_seq)
        .ok_or(EpochError::Corrupt("watermarks run backwards"))?;
    let work = source.work(from_seq, watermark.to_seq).await?;
    let miners = miner_inputs(&work, &balances)?;
    let view = chain_view(chain, config.netuid, claim.end(), price).await?;
    let pay = pay_epoch_of(claim, view.tempo).ok_or(EpochError::Range("pay epoch"))?;
    // Only the cards this range's work cites: a rebuilt old close reads its own, a close of
    // carried balances alone reads none.
    let cards = source.rate_cards(&cited_versions(&work)).await?;
    let work_hash = if watermark.work_recorded {
        Some(work_hash(&work).map_err(|_| EpochError::Range("work rows"))?)
    } else {
        None
    };
    let facts = CloseFacts {
        key,
        claim,
        pay,
        view,
        watermarks,
        earlier,
        work_hash,
        burn_uid: config.burn_uid,
        rates: cited_cards(&work, cards)?,
        miners,
        work,
    };
    debug_assert!(facts.pay.immediately_follows(&facts.claim), "work of N is paid in N+1 (C4)");
    Ok(facts)
}

/// The price the stored summary of epoch `key` was signed with, if one is stored: a close run
/// again (a restart) and the auditor rebuild the same bytes from it, and need no fresh quote.
pub async fn stored_price<S: EpochSource>(
    source: &S,
    key: i64,
) -> Result<Option<PoolPrice>, EpochError> {
    let Some(kept) = source.summary_at(key).await? else { return Ok(None) };
    let summary = EpochSummary::parse(&kept.bytes)
        .map_err(|_| EpochError::Corrupt("a stored summary does not parse"))?;
    debug_assert_eq!(kept.key, key, "the summary asked for");
    Ok(Some(PoolPrice::UnitsPerAlpha(summary.pool.units_per_alpha())))
}
