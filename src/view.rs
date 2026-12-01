//! The chain at a close block as the payout core needs it. Read at one block, so the auditor,
//! reading the same block later, sees exactly what the signer saw.

use sn46_chain::ChainClient;
use sn46_payout::summary::{Metagraph, Payee};
use sn46_types::epoch::{ConsensusMode, Pool, PoolInputs};
use sn46_types::ids::{Block, Netuid};

use crate::EpochError;

/// The chain's side of one close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainView {
    pub metagraph: Metagraph,
    pub pool: Pool,
    pub mode: ConsensusMode,
    pub tempo: u16,
}

/// Who holds which UID, with the owner's coldkey marked: the chain burns what those UIDs earn.
pub fn payout_metagraph(graph: &sn46_chain::Metagraph) -> Result<Metagraph, EpochError> {
    let payees = graph
        .neurons
        .iter()
        .map(|n| Payee {
            hotkey: n.hotkey,
            uid: n.uid,
            owner_coldkey: n.coldkey == graph.owner_coldkey,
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
    units_per_alpha: u64,
) -> Result<ChainView, EpochError> {
    let before = Block::new(epoch_block.get().saturating_sub(1));
    let params = chain.subnet_at(netuid, epoch_block).await?;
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
}

/// The epoch block that paid the row of a claim epoch ending at `claim_end`: the first epoch to
/// run after it (its pay epoch's end, however late the chain ran it). `None` while it has not
/// run. Credits are read there and nowhere else (signer Codex pass 1).
pub async fn paying_boundary<C: ChainClient>(
    chain: &C,
    netuid: Netuid,
    claim_end: Block,
) -> Result<Option<Block>, EpochError> {
    let head = chain.head().await?.block;
    let mut epoch = chain.last_epoch_at(netuid, head).await?;
    if epoch <= claim_end {
        return Ok(None);
    }
    // Walk back to the first epoch after the claim; an outage may have spanned several.
    for _ in 0..PAYING_WALK_MAX {
        let before = chain.last_epoch_at(netuid, Block::new(epoch.get().saturating_sub(1))).await?;
        if before <= claim_end {
            debug_assert!(epoch > claim_end);
            return Ok(Some(epoch));
        }
        epoch = before;
    }
    Err(EpochError::Range("the paying boundary is further back than a close walks"))
}

/// The most epochs walked back to find a paying boundary: about ten days of six-hour epochs.
pub const PAYING_WALK_MAX: u32 = 40;
