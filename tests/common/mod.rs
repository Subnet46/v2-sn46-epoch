//! One harness for both ledgers a close can read ([`Ledger`]): the memory ledger, and a fresh,
//! migrated database per test on the throwaway Postgres of the router repo's
//! `scripts/test-pg.sh`. With them a fake chain with a burn UID, our validator and one miner, a
//! close made the way the signer makes one and an audit made the way the auditor makes one.
//! Without `SN46_LEDGER_TEST_URL` (an admin URL) every database test prints SKIPPED and passes.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::disallowed_macros,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_chain::fake::{FakeChain, FakeSubnet};
use sn46_chain::{ChainClient, Neuron, Runtime, SubnetParams};
use sn46_epoch::boundary::record_boundary;
use sn46_epoch::close::{CloseFacts, Closing, EpochConfig, gather};
use sn46_epoch::feed::work_hash;
use sn46_epoch::inputs::{Work, owed_mismatch};
use sn46_epoch::mem::{MemLedger, MemSource};
use sn46_epoch::source::{EpochSource, PayoutRow, StoredSummary, Watermark};
use sn46_epoch::store::{PgSource, Store};
use sn46_epoch::view::PoolPrice;
use sn46_epoch::{EpochError, epoch_between, key_of};
use sn46_hop::signed::summary_hash;
use sn46_payout::summary::{audit, build_summary};
use sn46_types::epoch::{ConsensusMode, EpochSummary};
use sn46_types::ids::{
    AttemptNo, Block, Coldkey, CustomerId, EpochId, Hotkey, KeyId, Model, Netuid, Network, Payee,
    Provider, RateVersion, RequestId, RouterInstance, SlotId, SlotNo, Uid, UnixMillis,
};
use sn46_types::money::Funding;
use sn46_types::outcome::{FaultSide, Served};
use sn46_types::record::{HedgeRole, LeasePart, Seq, SettlementFields, SettlementRecord};
use sn46_types::request::Caller;
use sn46_types::routing::SpeedStep;
use sn46_types::units::{Amount, Owed, TokenCounts, Tokens, Units};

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
    /// As control's ledger endpoint: the role `sn46_feed`.
    pub store: Store,
    pub url: String,
    feed_url: String,
    admin: String,
    name: String,
    /// The router sequence of the next settlement.
    next_seq: AtomicU64,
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
        // Everything the epoch crate does, it does with the endpoint's grants and no others.
        let feed_url = format!("{url}?options=-c%20role%3Dsn46_feed");
        let store = Store::connect(&feed_url, 4).unwrap();
        let next_seq = AtomicU64::new(1);
        let db = Self { ledger, store, url, feed_url, admin, name, next_seq };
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

    /// A connection as control's boundary job holds one: the role `sn46_feed`.
    pub async fn feed(&self) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.feed_url).await.unwrap()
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

/// What both ledgers offer a test: what routers and control write, and a validator's view.
#[allow(async_fn_in_trait)]
pub trait Ledger {
    type Source: EpochSource;
    /// Appends `work` to the settlement journal.
    async fn settle(&self, work: &[Settled]);
    /// Records the watermark of epoch `key` at the journal's end, as the boundary job does.
    async fn record_watermark(&self, key: i64) -> Result<Watermark, EpochError>;
    /// Records a watermark as the signer of before did: at the journal's end, with no work set.
    async fn record_legacy_watermark(&self, key: i64) -> Result<Watermark, EpochError>;
    /// Holds `validator`'s summary as a seeded ledger does: one signed before work sets were
    /// recorded, which no source stores any more.
    async fn seed_summary(&self, validator: Hotkey, stored: &StoredSummary);
    /// Loads a rate file as control does: its bytes, under its version.
    async fn load_card(&self, version: u32, body: &str);
    /// Names the reference validator.
    async fn set_reference(&self, validator: Hotkey);
    fn source(&self, validator: Hotkey) -> Self::Source;
}

impl Ledger for MemLedger {
    type Source = MemSource;
    async fn settle(&self, work: &[Settled]) {
        for settled in work {
            MemLedger::settle(self, settled.work());
        }
    }
    async fn record_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        MemLedger::record_watermark(self, key)
    }
    async fn load_card(&self, version: u32, body: &str) {
        assert!(MemLedger::load_card(self, version, body.as_bytes()), "version {version} twice");
    }
    async fn record_legacy_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        MemLedger::record_legacy_watermark(self, key)
    }
    async fn seed_summary(&self, validator: Hotkey, stored: &StoredSummary) {
        // The memory ledger has no watermark that waits for its work set: one without is seeded.
        let source = MemLedger::source(self, validator);
        assert_eq!(source.store_summary(stored).await.as_ref(), Ok(stored));
    }
    async fn set_reference(&self, validator: Hotkey) {
        MemLedger::set_reference(self, validator);
    }
    fn source(&self, validator: Hotkey) -> MemSource {
        MemLedger::source(self, validator)
    }
}

impl Ledger for TestDb {
    type Source = PgSource;
    async fn settle(&self, work: &[Settled]) {
        let first = self.next_seq.fetch_add(work.len() as u64, Ordering::Relaxed);
        let batch: Vec<(Seq, SettlementRecord)> = work
            .iter()
            .zip(first..)
            .map(|(settled, seq)| (Seq::new(seq), settled.record(u128::from(seq))))
            .collect();
        self.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    }
    async fn record_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        record_boundary(&mut self.feed().await, key, NOW).await
    }
    async fn record_legacy_watermark(&self, key: i64) -> Result<Watermark, EpochError> {
        let to_seq = self.ledger.epoch_watermark().await.unwrap();
        self.sql(&format!("INSERT INTO validator.epoch_watermarks VALUES ({key}, {to_seq}, 0)"))
            .await
            .unwrap();
        Ok(Watermark { to_seq, work_recorded: false })
    }
    async fn seed_summary(&self, validator: Hotkey, stored: &StoredSummary) {
        let hex = |bytes: &[u8]| -> String {
            let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("'\\x{digits}'")
        };
        let previous = match stored.previous {
            Some(p) => format!("{}, {}, {}", hex(&p.hash), hex(p.validator.public_key()), p.key),
            None => "NULL, NULL, NULL".into(),
        };
        self.sql(&format!(
            "INSERT INTO validator.summaries (validator, epoch, hash, bytes, signer_sig, \
             previous, previous_validator, previous_epoch) VALUES ({}, {}, {}, {}, {}, {previous})",
            hex(validator.public_key()),
            stored.key,
            hex(&stored.hash),
            hex(&stored.bytes),
            hex(&stored.signature),
        ))
        .await
        .unwrap();
    }
    async fn set_reference(&self, validator: Hotkey) {
        let hex: String = validator.public_key().iter().map(|b| format!("{b:02x}")).collect();
        let mut feed = self.feed().await;
        diesel::sql_query(format!(
            "INSERT INTO validator.reference (hotkey) VALUES ('\\x{hex}') \
             ON CONFLICT (one) DO UPDATE SET hotkey = EXCLUDED.hotkey"
        ))
        .execute(&mut feed)
        .await
        .unwrap();
    }
    async fn load_card(&self, version: u32, body: &str) {
        let body = body.replace('\'', "''");
        self.sql(&format!(
            "INSERT INTO ledger.rate_cards VALUES ({version}, convert_to('{body}', 'UTF8'), 0)"
        ))
        .await
        .unwrap();
    }
    fn source(&self, validator: Hotkey) -> PgSource {
        self.store.source(validator)
    }
}

/// One answer the miner served: what the ledger journal keeps of it for the close.
#[derive(Debug, Clone, Copy)]
pub struct Settled {
    pub model: Model,
    pub rate: u32,
    pub provider: Provider,
    pub prompt: u64,
    pub completion: u64,
    pub owed: u64,
    pub expected_cached: u64,
    pub speed: Option<SpeedStep>,
    /// The miner's own side cut the stream: the outcome does not pay.
    pub cut: bool,
    /// The miner who served it (under `MINER_UID`).
    pub miner: Hotkey,
}

impl Settled {
    /// `prompt` prompt tokens of `model` under rate version `rate`, owed `owed` units.
    pub const fn new(model: Model, rate: u32, prompt: u64, owed: u64) -> Self {
        Self {
            model,
            rate,
            provider: Provider::DeepInfra,
            prompt,
            completion: 0,
            owed,
            expected_cached: 0,
            speed: None,
            cut: false,
            miner: MINER,
        }
    }

    fn tokens(&self) -> Tokens {
        let (prompt, completion) = (self.prompt, self.completion);
        Tokens::new(TokenCounts { prompt, cached: 0, completion, reasoning: 0 }).unwrap()
    }

    fn served(&self) -> Served {
        if self.cut {
            Served::Interrupted { side: FaultSide::Miner, delivered: self.tokens() }
        } else {
            Served::Completed { provider: self.tokens(), ours: None }
        }
    }

    /// The work row the journal record gives (`store::work_of`), for the memory ledger.
    pub fn work(&self) -> Work {
        Work {
            hotkey: self.miner,
            uid: MINER_UID,
            model: self.model,
            rate: RateVersion::new(self.rate),
            tokens: self.tokens(),
            owed: Owed::new(Units::new(self.owed)),
            provider: self.provider,
            speed: self.speed,
            pays: self.served().pays_miner(),
            expected_cached: self.expected_cached,
        }
    }

    fn record(&self, request: u128) -> SettlementRecord {
        let charge = |u| Amount::new(Units::new(u));
        // A stream the miner's side broke charges the customer nothing.
        let charged = if self.cut { 0 } else { 1_500 };
        SettlementRecord::new(SettlementFields {
            expected_cached: self.expected_cached,
            request: RequestId::from_random(request),
            caller: Caller { customer: CustomerId::new(1), key: KeyId::new(1) },
            held: charge(2_000),
            priced: charge(charged),
            charged: charge(charged),
            shortfall: charge(0),
            owed: Amount::new(Units::new(self.owed)),
            parts: [
                LeasePart { token: 0, amount: charge(0) },
                LeasePart { token: 0, amount: charge(0) },
            ],
            served: self.served(),
            funding: Funding::Cash,
            attempt: AttemptNo::from_wire(1).unwrap(),
            router: RouterInstance::new(1),
            payee: Payee::Uid(MINER_UID),
            slot: Some(SlotId { hotkey: self.miner, no: SlotNo::new(1).unwrap() }),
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

/// Runs the chain to its next boundary and records the watermark of the epoch that ended.
pub async fn boundary<L: Ledger>(ledger: &L, fake: &FakeChain) -> EpochId {
    let claim = next_epoch(fake).await;
    ledger.record_watermark(key_of(&claim).unwrap()).await.unwrap();
    claim
}

/// The facts of the close of `claim` at `price`, from its recorded watermark.
pub async fn facts_of<S: EpochSource>(
    source: &S,
    fake: &FakeChain,
    claim: EpochId,
    price: PoolPrice,
) -> Result<CloseFacts, EpochError> {
    let watermark = source.watermark_at(key_of(&claim).unwrap()).await?.expect("no watermark");
    gather(source, &fake.client(VALIDATOR), &config(), Closing { claim, watermark, price }).await
}

/// The summary of `facts` as the signer would store it.
pub fn summary_of(facts: &CloseFacts) -> (EpochSummary, StoredSummary) {
    let built = build_summary(&facts.context(), facts.miners.clone()).unwrap();
    let stored = StoredSummary {
        key: facts.key,
        hash: summary_hash(&built.summary),
        previous: facts.predecessor(),
        bytes: built.summary.to_bytes(),
        signature: vec![0; 64],
    };
    (built.summary, stored)
}

/// Closes `claim` the way the signer does: facts from its watermark, summary, store.
pub async fn close<S: EpochSource>(
    source: &S,
    fake: &FakeChain,
    claim: EpochId,
) -> (EpochSummary, StoredSummary) {
    let facts = facts_of(source, fake, claim, PRICE).await.unwrap();
    let (summary, stored) = summary_of(&facts);
    // A summary names the work set its close read, exactly when one is recorded.
    let recorded = source.watermark_at(facts.key).await.unwrap().unwrap().work_recorded;
    assert_eq!(summary.work, recorded.then(|| work_hash(&facts.work).unwrap()));
    assert_eq!(source.store_summary(&stored).await.unwrap(), stored);
    (summary, stored)
}

/// Closes `claim` over a watermark of before work sets, as the signer of before did, and seeds
/// the ledger with the summary: no work hash in it.
pub async fn close_seeded<L: Ledger>(
    ledger: &L,
    fake: &FakeChain,
    claim: EpochId,
) -> (EpochSummary, StoredSummary) {
    let facts = facts_of(&ledger.source(VALIDATOR), fake, claim, PRICE).await.unwrap();
    let (summary, stored) = summary_of(&facts);
    assert_eq!(summary.work, None);
    ledger.seed_summary(VALIDATOR, &stored).await;
    (summary, stored)
}

/// What the auditor does with a stored summary: the facts again from the ledger at the summary's
/// own price, every settlement's owed recomputed from its card, the payout audit, and the rebuild
/// compared byte for byte. `Err` with the check that failed.
pub async fn audit_like_the_auditor<S: EpochSource>(
    source: &S,
    fake: &FakeChain,
    bytes: &[u8],
) -> Result<(), String> {
    let summary = EpochSummary::parse(bytes).unwrap();
    let price = PoolPrice::UnitsPerAlpha(summary.pool.units_per_alpha());
    let facts = facts_of(source, fake, summary.claim_epoch, price).await.unwrap();
    if let Some(bad) = owed_mismatch(&facts.work, &facts.rates) {
        return Err(format!("owed: settlement {} pays {:?}", bad.index, bad.recomputed));
    }
    audit(&summary, &facts.context()).map_err(|e| format!("recomputed: {e}"))?;
    let rebuilt = build_summary(&facts.context(), facts.miners.clone()).unwrap();
    if rebuilt.summary.to_bytes() != bytes {
        return Err("ledger: the ledger inside the watermarks gives another summary".into());
    }
    Ok(())
}

/// The payout lines that settle `summary` with `carried` units left to each line.
pub fn payouts_of(summary: &EpochSummary, carried: u64, idle: Option<u32>) -> Vec<PayoutRow> {
    summary
        .miners
        .iter()
        .map(|line| PayoutRow {
            uid: line.uid,
            hotkey: line.hotkey,
            claim: line.claim,
            credited: Units::new(line.claim.units().get() - carried),
            carried: Owed::new(Units::new(carried)),
            dust_written_off: Owed::ZERO,
            idle_epochs: idle,
        })
        .collect()
}
