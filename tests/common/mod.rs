//! A fresh, migrated ledger database per test on the throwaway Postgres of the router repo's
//! `scripts/test-pg.sh`, a fake chain with a burn UID, our validator and one miner, and a close
//! made the way the signer makes one. Without `SN46_LEDGER_TEST_URL` (an admin URL) every database
//! test prints SKIPPED and passes.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::disallowed_macros,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use std::sync::atomic::{AtomicU32, Ordering};

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_chain::fake::{FakeChain, FakeSubnet};
use sn46_chain::{ChainClient, Neuron, Runtime, SubnetParams};
use sn46_epoch::close::{CloseFacts, Closing, EpochConfig, gather};
use sn46_epoch::store::{Store, StoredSummary};
use sn46_epoch::view::PoolPrice;
use sn46_epoch::{epoch_between, key_of};
use sn46_hop::signed::summary_hash;
use sn46_payout::summary::build_summary;
use sn46_types::epoch::{ConsensusMode, EpochSummary};
use sn46_types::ids::{
    AttemptNo, Block, Coldkey, CustomerId, EpochId, Hotkey, KeyId, Model, Netuid, Network, Payee,
    Provider, RateVersion, RequestId, RouterInstance, SlotId, SlotNo, Uid, UnixMillis,
};
use sn46_types::money::Funding;
use sn46_types::outcome::Served;
use sn46_types::record::{HedgeRole, LeasePart, Seq, SettlementFields, SettlementRecord};
use sn46_types::request::Caller;
use sn46_types::routing::SpeedStep;
use sn46_types::units::{Amount, TokenCounts, Tokens, Units};

static NEXT: AtomicU32 = AtomicU32::new(0);
pub const NETUID: Netuid = Netuid::new(9);
pub const NOW: u64 = 1_800_000_000_000;
pub const VALIDATOR: Hotkey = Hotkey::from_public_key([2; 32]);
pub const MINER: Hotkey = Hotkey::from_public_key([7; 32]);
pub const MINER_UID: Uid = Uid::new(5);
/// The fake's moving alpha price (I96F32 bits, just over 0.01 TAO) and the TAO quote in cents:
/// together 1,000,000 units per alpha.
pub const MOVING_PRICE_BITS: u128 = 42_949_673;
pub const PRICE: PoolPrice = PoolPrice::TaoUsdCents(1);

/// A posted card of `model` that pays `per_prompt` units per prompt token and nothing else, so a
/// settlement of `n` prompt tokens is owed `n x per_prompt`.
pub fn posted_card(version: u32, model: Model, per_prompt: u64) -> String {
    let model = toml::Value::try_from(model).unwrap();
    format!(
        "version = {version}\nmodel = {model}\n\
         price = {{ prompt = 3300, cached = 66, completion = 13200 }}\n\
         payout = {{ prompt = {per_prompt}, cached = 0, completion = 0 }}\n"
    )
}

pub struct TestDb {
    /// As the database owner: fills the ledger like routers do.
    pub ledger: sn46_ledger::Ledger,
    pub store: Store,
    pub url: String,
    admin: String,
    name: String,
}

impl TestDb {
    pub async fn new(test: &str) -> Option<Self> {
        let Ok(admin) = std::env::var("SN46_LEDGER_TEST_URL") else {
            eprintln!("SKIPPED {test}: SN46_LEDGER_TEST_URL is not set");
            return None;
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let name =
            format!("e_{}_{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed), nanos);
        let mut conn = AsyncPgConnection::establish(&admin).await.unwrap();
        diesel::sql_query(format!("CREATE DATABASE {name}")).execute(&mut conn).await.unwrap();
        let (base, _) = admin.rsplit_once('/').unwrap();
        let url = format!("{base}/{name}");
        sn46_ledger::db::migrate(&url).await.unwrap();
        let ledger = sn46_ledger::Ledger::connect(&url, 8).unwrap();
        let store = Store::connect(&url, 4).unwrap();
        let db = Self { ledger, store, url, admin, name };
        db.sql("INSERT INTO ledger.customers VALUES (1, 1, 'prepaid', 0)").await.unwrap();
        db.sql("INSERT INTO ledger.wallets (customer, pot, cash) VALUES (1, 1, 100000000000)")
            .await
            .unwrap();
        Some(db)
    }

    pub async fn sql(&self, statement: &str) -> Result<usize, diesel::result::Error> {
        let mut conn = AsyncPgConnection::establish(&self.url).await.unwrap();
        diesel::sql_query(statement).execute(&mut conn).await
    }

    /// Loads a rate file as control does: its bytes, under its version.
    pub async fn load_card(&self, version: u32, body: &str) {
        let body = body.replace('\'', "''");
        self.sql(&format!(
            "INSERT INTO ledger.rate_cards VALUES ({version}, convert_to('{body}', 'UTF8'), 0)"
        ))
        .await
        .unwrap();
    }

    /// Settles `work` as consecutive ledger records from `first_seq`.
    pub async fn settle(&self, first_seq: u64, work: &[Settled]) {
        let batch: Vec<(Seq, SettlementRecord)> = work
            .iter()
            .enumerate()
            .map(|(i, settled)| {
                let seq = first_seq + i as u64;
                (Seq::new(seq), settled.record(u128::from(seq)))
            })
            .collect();
        self.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    }

    pub async fn finish(self) {
        drop(self.store);
        drop(self.ledger);
        let mut conn = AsyncPgConnection::establish(&self.admin).await.unwrap();
        let _ = diesel::sql_query(format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .execute(&mut conn)
            .await;
    }
}

/// One answer the miner served: what the ledger journal keeps of it for the close.
#[derive(Debug, Clone, Copy)]
pub struct Settled {
    pub model: Model,
    pub rate: u32,
    pub provider: Provider,
    pub prompt: u64,
    pub owed: u64,
    pub expected_cached: u64,
    pub speed: Option<SpeedStep>,
}

impl Settled {
    /// `prompt` prompt tokens of `model` under rate version `rate`, owed `owed` units.
    pub const fn new(model: Model, rate: u32, prompt: u64, owed: u64) -> Self {
        let provider = Provider::DeepInfra;
        Self { model, rate, provider, prompt, owed, expected_cached: 0, speed: None }
    }

    fn record(&self, request: u128) -> SettlementRecord {
        let charge = |u| Amount::new(Units::new(u));
        let counts = TokenCounts { prompt: self.prompt, cached: 0, completion: 0, reasoning: 0 };
        let tokens = Tokens::new(counts).unwrap();
        SettlementRecord::new(SettlementFields {
            expected_cached: self.expected_cached,
            request: RequestId::from_random(request),
            caller: Caller { customer: CustomerId::new(1), key: KeyId::new(1) },
            held: charge(2_000),
            priced: charge(1_500),
            charged: charge(1_500),
            shortfall: charge(0),
            owed: Amount::new(Units::new(self.owed)),
            parts: [
                LeasePart { token: 0, amount: charge(0) },
                LeasePart { token: 0, amount: charge(0) },
            ],
            served: Served::Completed { provider: tokens, ours: None },
            funding: Funding::Cash,
            attempt: AttemptNo::from_wire(1).unwrap(),
            router: RouterInstance::new(1),
            payee: Payee::Uid(MINER_UID),
            slot: Some(SlotId { hotkey: MINER, no: SlotNo::new(1).unwrap() }),
            group: 0,
            provider: self.provider,
            model: self.model,
            rate_version: RateVersion::new(self.rate),
            ttft_ms: 300,
            tokens_per_sec: 80,
            hedge: HedgeRole::None,
            speed: self.speed,
            recovered: false,
            at: UnixMillis::new(NOW),
        })
        .unwrap()
    }
}

fn neuron(uid: u16, hotkey: Hotkey, coldkey: [u8; 32], stake: u64, permit: bool) -> Neuron {
    Neuron {
        uid: Uid::new(uid),
        hotkey,
        coldkey: Coldkey::from_public_key(coldkey),
        validator_permit: permit,
        stake_rao: stake,
    }
}

/// UID 0 the owner's (the burn UID), UID 1 our validator (stake leader), UID 5 the miner.
pub fn chain() -> FakeChain {
    let fake = FakeChain::new(FakeSubnet {
        runtime: Runtime { spec_version: 497 },
        params: SubnetParams {
            netuid: NETUID,
            tempo: 40,
            mode: ConsensusMode::Null,
            commit_reveal: false,
            weights_rate_limit: 5,
            activity_cutoff_blocks: sn46_chain::activity_cutoff_blocks(13_889, 40),
            last_epoch_block: Block::new(1_000),
            reveal_period_epochs: 1,
            version_key: 0,
        },
        owner_coldkey: Coldkey::from_public_key([1; 32]),
        neurons: vec![
            neuron(0, Hotkey::from_public_key([10; 32]), [1; 32], 0, false),
            neuron(1, VALIDATOR, [11; 32], 1_000_000, true),
            neuron(MINER_UID.get(), MINER, [15; 32], 0, false),
        ],
        emission_per_block: 1_000_000_000,
    });
    fake.set_moving_price(MOVING_PRICE_BITS);
    fake
}

pub fn config() -> EpochConfig {
    EpochConfig {
        network: Network::Local,
        netuid: NETUID,
        burn_uid: Uid::new(0),
        validator: VALIDATOR,
    }
}

/// Runs the chain to its next epoch boundary and returns the claim epoch that ended there.
pub async fn next_epoch(fake: &FakeChain) -> EpochId {
    fake.advance(fake.blocks_to_epoch());
    let client = fake.client(VALIDATOR);
    let end = client.subnet(NETUID).await.unwrap().last_epoch_block;
    let previous = client.last_epoch_at(NETUID, Block::new(end.get() - 1)).await.unwrap();
    epoch_between(Network::Local, NETUID, previous, end).unwrap()
}

/// The watermark of `claim`, recorded once, and the facts of its close at `price`.
pub async fn facts_of(
    db: &TestDb,
    fake: &FakeChain,
    claim: EpochId,
    price: PoolPrice,
) -> Result<CloseFacts, sn46_epoch::EpochError> {
    let key = key_of(&claim).unwrap();
    let watermark = db.ledger.epoch_watermark().await.unwrap();
    let to_seq = db.store.record_watermark(key, watermark, NOW).await.unwrap();
    gather(&db.store, &fake.client(VALIDATOR), &config(), Closing { claim, to_seq, price }).await
}

/// Closes `claim` the way the signer does: watermark, facts, summary, store.
pub async fn close(db: &TestDb, fake: &FakeChain, claim: EpochId) -> (EpochSummary, StoredSummary) {
    let facts = facts_of(db, fake, claim, PRICE).await.unwrap();
    let built = build_summary(&facts.context(), facts.miners.clone()).unwrap();
    let stored = StoredSummary {
        key: facts.key,
        hash: summary_hash(&built.summary),
        previous: facts.previous_key.map(|_| facts.previous),
        bytes: built.summary.to_bytes(),
        signature: vec![0; 64],
    };
    db.store.store_summary(&stored).await.unwrap();
    (built.summary, stored)
}
