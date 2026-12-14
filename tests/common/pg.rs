//! The Postgres half of the harness: a fresh, migrated database per test, the epoch crate
//! connected to it as control's ledger endpoint is (`sn46_feed`).

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_epoch::EpochError;
use sn46_epoch::boundary::record_boundary;
use sn46_epoch::source::{StoredSummary, Watermark};
use sn46_epoch::store::{PgSource, Store};
use sn46_types::ids::{Hotkey, UnixMillis};
use sn46_types::record::{Seq, SettlementRecord};

use super::{Ledger, NOW, Settled};

static NEXT: AtomicU32 = AtomicU32::new(0);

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
