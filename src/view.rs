//! The chain at a close block as the payout core needs it. Read at one block, so the auditor,
//! reading the same block later, sees exactly what the signer saw.

use sn46_chain::{ChainClient, ClientError, REVEAL_LAG_MAX, first_epoch_from};
use sn46_payout::credit::{CreditLine, credited_from_emissions};
use sn46_payout::summary::{Metagraph, Payee};
use sn46_types::epoch::{AlphaRao, ConsensusMode, EpochSummary, Pool, PoolInputs, WeightRow};
use sn46_types::ids::{Block, Hotkey, Netuid};

use crate::EpochError;

/// The price a close values the pool at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolPrice {
    /// The signer's TAO/USD quote in cents: valued at the chain's moving alpha price in TAO at
    /// the close block times this quote.
    TaoUsdCents(u64),
    /// The auditor's rebuild: the price the summary was signed with, once checked.
    UnitsPerAlpha(u64),
}

/// Customer units per alpha for a moving price (I96F32 bits: TAO per alpha times 2^32) and a
/// TAO/USD quote in cents: `bits x cents x 10^8 / 2^32` (`Units::ONE_USD` is 10^10, a cent 10^8).
/// `None` when the result is zero or does not fit.
pub fn units_per_alpha_from(moving_price_bits: u128, tao_usd_cents: u64) -> Option<u64> {
    let units =
        moving_price_bits.checked_mul(u128::from(tao_usd_cents))?.checked_mul(UNITS_PER_CENT)?
            >> 32;
    u64::try_from(units).ok().filter(|u| *u > 0)
}

const UNITS_PER_CENT: u128 = 100_000_000;

/// The chain's side of one close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainView {
    pub metagraph: Metagraph,
    pub pool: Pool,
    pub mode: ConsensusMode,
    pub tempo: u16,
}

/// Who holds which UID, with the owner's marked: the chain burns what the hotkeys of the owner's
/// coldkey and the `SubnetOwnerHotkey` earn (`get_owner_hotkeys`), so those are never payees and
/// one of them holds the burn UID.
pub fn payout_metagraph(graph: &sn46_chain::Metagraph) -> Result<Metagraph, EpochError> {
    let payees = graph
        .neurons
        .iter()
        .map(|n| Payee {
            hotkey: n.hotkey,
            uid: n.uid,
            owner_coldkey: n.coldkey == graph.owner_coldkey || graph.is_owner_hotkey(&n.hotkey),
        })
        .collect();
    Ok(Metagraph::new(payees)?)
}

/// The miners' pool the pay epoch will collect, estimated from the epoch that just ended:
/// `PendingServerEmission` one block before the epoch block, scaled from `tempo - 1` collecting
/// blocks to `tempo`. The emission per block of a subnet changes slowly; a pool estimated a few
/// percent off moves only the burn share, never a miner past its claim (`row_from_claims`).
pub fn pool_estimate(pending_before_epoch: u64, tempo: u16, units_per_alpha: u64) -> Pool {
    let collecting = u128::from(tempo.saturating_sub(1).max(1));
    let scaled = u128::from(pending_before_epoch)
        .saturating_mul(u128::from(tempo))
        .checked_div(collecting)
        .unwrap_or(0);
    let alpha_rao = u64::try_from(scaled).unwrap_or(u64::MAX);
    debug_assert!(
        alpha_rao >= pending_before_epoch,
        "a pool is never less than what was collected"
    );
    Pool::new(PoolInputs { alpha_rao, units_per_alpha })
}

/// Reads the chain's side of the close of the epoch that ended at `epoch_block`.
pub async fn chain_view<C: ChainClient>(
    chain: &C,
    netuid: Netuid,
    epoch_block: Block,
    price: PoolPrice,
) -> Result<ChainView, EpochError> {
    let before = Block::new(epoch_block.get().saturating_sub(1));
    let params = chain.subnet_at(netuid, epoch_block).await?;
    let units_per_alpha = match price {
        PoolPrice::UnitsPerAlpha(units) => units,
        PoolPrice::TaoUsdCents(cents) => {
            let moving = chain.moving_price_at(netuid, epoch_block).await?;
            units_per_alpha_from(moving, cents).ok_or(EpochError::Range("pool price"))?
        }
    };
    let graph = chain.metagraph_at(netuid, epoch_block).await?;
    let pending = chain.pending_server_emission_at(netuid, before).await?;
    Ok(ChainView {
        metagraph: payout_metagraph(&graph)?,
        pool: pool_estimate(pending, params.tempo, units_per_alpha),
        mode: params.mode,
        tempo: params.tempo,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pool_is_the_last_epochs_collection_scaled_to_a_whole_tempo() {
        // 410 rao a block for 39 blocks before the epoch block: 40 blocks' worth.
        assert_eq!(pool_estimate(410 * 39, 40, 7).alpha_rao(), 410 * 40);
        assert_eq!(pool_estimate(0, 40, 7).alpha_rao(), 0);
        assert_eq!(pool_estimate(5, 1, 7).alpha_rao(), 5, "a one-block tempo collects one block");
    }

    #[test]
    fn the_price_is_the_moving_price_times_the_tao_quote() {
        // 0.00205 TAO per alpha at $146.88: $0.301 per alpha, 3.01e9 units.
        let bits = (205u128 << 32) / 100_000;
        let units = units_per_alpha_from(bits, 14_688).unwrap();
        assert!((3_010_000_000..3_012_000_000).contains(&units), "{units}");
        let one_usd = u128::from(sn46_types::units::Units::ONE_USD.get());
        assert_eq!(UNITS_PER_CENT * 100, one_usd, "a cent is a hundredth of a dollar");
        assert_eq!(units_per_alpha_from(1 << 32, 10), Some(1_000_000_000), "1 TAO at $0.10");
        assert_eq!(units_per_alpha_from(0, 14_688), None, "no price is refused");
        assert_eq!(units_per_alpha_from(1 << 32, 0), None);
        assert_eq!(units_per_alpha_from(u128::MAX, 2), None, "overflow is refused");
        assert_eq!(units_per_alpha_from(1 << 80, 100_000_000), None, "past 64 bits is refused");
    }
}

/// The epoch block that paid the row of a claim epoch ending at `claim_end`: the first epoch to
/// run after it, unless `validator`'s reveal of that row landed after that epoch ran (the DO
/// localnet reveals one block late, 1 Dec), and then the first epoch at or after the reveal.
/// `None` until that is known: the epoch has not run, or the blocks a reveal may land in are not
/// all on chain yet. Credits are read there and nowhere else (signer Codex pass 1).
pub async fn paying_boundary<C: ChainClient>(
    chain: &C,
    netuid: Netuid,
    claim_end: Block,
    validator: &Hotkey,
) -> Result<Option<Block>, EpochError> {
    let after = Block::new(claim_end.get().saturating_add(1));
    let Some(first) = first_epoch_from(chain, netuid, after).await? else {
        return Ok(None);
    };
    // A plain row (mode B, or commit-reveal off) has no reveal: it paid at the first epoch.
    if !chain.subnet_at(netuid, first).await?.commit_reveal {
        return Ok(Some(first));
    }
    let head = chain.head().await?.block.get();
    let last = first.get().saturating_add(REVEAL_LAG_MAX);
    for block in first.get()..=last.min(head) {
        if chain.revealed_row_at(netuid, validator, Block::new(block)).await?.is_some() {
            return Ok(first_epoch_from(chain, netuid, Block::new(block)).await?);
        }
    }
    Ok((head >= last).then_some(first))
}

/// What the epoch at `paid_at` credited each of `summary`'s lines, in line order: what it paid
/// the line's UID as miner incentive (its `IncentiveAlphaEmittedToMiners` event), never the change
/// of the hotkey's stake, which also holds stake dividends and moved stake (validator issue 14,
/// ADR 0009 addendum of 2 Dec). The one place the signer's settlement and the auditor's check of it
/// take credits from.
///
/// - A line counts only while its UID was held by its hotkey as the coinbase saw it (it runs in
///   `on_initialize`, before the block's extrinsics, so in the state of `paid_at - 1`), and that
///   hotkey is the owner's neither then nor at `paid_at` (the chain burns what the owner's hotkeys
///   are paid, and may change the owner inside the coinbase): when in doubt, nothing is credited
///   and the claim carries.
/// - Under null consensus our row is what pays, and counts only when our UID holds the permit at
///   `paid_at` (elected in that epoch, which writes it) and the row that paid (revealed in
///   `paid_at`, a reveal running before the coinbase; else stored at `paid_at - 1`) is the
///   summary's; otherwise every line is credited 0 and its claim carries. The amounts are the
///   event's, not a split recomputed from the row: the chain's masks (a re-registered target, a
///   non-owner's self-weight) move shares and rounding (Codex pass 1), and the event already has
///   them.
/// - Under Yuma consensus decides the split; the event is what each UID got.
pub async fn credits_at<C: ChainClient>(
    chain: &C,
    netuid: Netuid,
    validator: &Hotkey,
    summary: &EpochSummary,
    paid_at: Block,
) -> Result<Vec<(Hotkey, AlphaRao)>, EpochError> {
    let before = Block::new(paid_at.get().saturating_sub(1));
    let holders = chain.metagraph_at(netuid, before).await?;
    let elected = chain.metagraph_at(netuid, paid_at).await?;
    let emitted = chain.miner_emission_at(netuid, paid_at).await?.ok_or(EpochError::Chain(
        ClientError::Decode("no miner emission at the paying epoch block"),
    ))?;
    // The coinbase may hand the subnet to a new owner before it pays (conviction): a hotkey the
    // owner holds on either side of the block is taken as burned (Codex pass 2). The hotkey is
    // looked up by itself, never by the UID it held, which may be someone else's after the block
    // (Codex pass 3); its coldkey never changes.
    let burned = |graph: &sn46_chain::Metagraph, n: &sn46_chain::Neuron| {
        graph.is_owner_hotkey(&n.hotkey) || n.coldkey == graph.owner_coldkey
    };
    let lines: Vec<CreditLine> = summary
        .miners
        .iter()
        .map(|line| {
            let holder = holders.neuron(line.uid).filter(|n| n.hotkey == line.hotkey);
            let payable = holder.is_some_and(|n| !burned(&holders, n) && !burned(&elected, n));
            CreditLine { uid: line.uid, payable }
        })
        .collect();
    let paid = match chain.subnet_at(netuid, before).await?.mode {
        ConsensusMode::Yuma => true,
        // Our UID as the coinbase saw it (a hotkey swap later in the block moves the hotkey, not
        // the row that paid), elected in the paying epoch (Codex pass 2).
        ConsensusMode::Null => match holders.uid_of(validator).and_then(|u| holders.neuron(u)) {
            Some(us) if elected_ours(&elected, validator, (us.uid, us.coldkey)) => {
                let ours = us.uid;
                let row = summary_row(summary)?;
                our_row_paid(chain, (netuid, paid_at), validator, ours, &row).await?
            }
            _ => false,
        },
    };
    let credited =
        if paid { credited_from_emissions(&emitted, &lines) } else { vec![0; lines.len()] };
    debug_assert_eq!(credited.len(), summary.miners.len(), "one credit per line");
    let hotkeys = summary.miners.iter().map(|line| line.hotkey);
    Ok(hotkeys.zip(credited).map(|(hotkey, rao)| (hotkey, AlphaRao::new(rao))).collect())
}

/// Whether the epoch at the paying block elected us: the elected UID holds our hotkey; or, after a
/// hotkey swap later in the block, it is the UID we held before it and still under our coldkey (a
/// UID pruning that renumbered a stranger onto it would not be). Codex passes 2 and 3.
fn elected_ours(
    elected: &sn46_chain::Metagraph,
    validator: &Hotkey,
    (ours, coldkey): (sn46_types::ids::Uid, sn46_types::ids::Coldkey),
) -> bool {
    let Some(leader) = elected.stake_leader().and_then(|uid| elected.neuron(uid)) else {
        return false;
    };
    leader.hotkey == *validator || (leader.uid == ours && leader.coldkey == coldkey)
}

/// The summary's row as `Weights` stores it: every line's weight and the burn entry.
pub fn summary_row(summary: &EpochSummary) -> Result<Vec<(sn46_types::ids::Uid, u16)>, EpochError> {
    let entries = summary.miners.iter().map(|line| (line.uid, line.weight)).collect();
    let burn = (summary.burn_uid, summary.burn_weight);
    let row = WeightRow::for_mode(summary.mode, entries, burn)
        .map_err(|_| EpochError::Corrupt("a summary whose lines are not a row"))?;
    Ok(row.stored())
}

/// Whether `row` is what the epoch at `paid_at` read as ours (our UID `ours`, elected there): a
/// row our reveal stored in `paid_at` (reveals run before the coinbase), else the row stored at
/// `paid_at - 1` (the coinbase runs before the block's extrinsics).
async fn our_row_paid<C: ChainClient>(
    chain: &C,
    (netuid, paid_at): (Netuid, Block),
    validator: &Hotkey,
    ours: sn46_types::ids::Uid,
    row: &[(sn46_types::ids::Uid, u16)],
) -> Result<bool, EpochError> {
    if let Some(revealed) = chain.revealed_row_at(netuid, validator, paid_at).await? {
        return Ok(revealed == row);
    }
    let before = Block::new(paid_at.get().saturating_sub(1));
    Ok(chain.weights_at(netuid, ours, before).await? == row)
}
