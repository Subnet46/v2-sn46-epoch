//! The ledger endpoint's wire (ADR 0026): what a validator sends control and what control
//! answers, one [`Request`] and one [`Answer`] per `EpochSource` method. Control's handlers and
//! the validator's adapter both use these types; no HTTP is here.
//!
//! Every call is `POST` to the request's [`Request::route`] with [`Request::encode`] as the body
//! and [`Answer::encode`] as the response body. Who calls is not in the body: the request is
//! signed ([`signing_bytes`]) by a key bound to the validator's hotkey, and every read and write
//! is that validator's. A write answers with what is stored.
//!
//! The encoding is binary and canonical: a magic with the version, the message kind, then fixed
//! big-endian integers, flags that are 0 or 1, and length-prefixed byte strings, each bounded.
//! Bytes that decode encode back to themselves, and nothing may follow a message.
//!
//! The calls, as request (route under `/v1/ledger/`) and the answer it gets:
//!
//! - `Watermark` (`watermark`): `Watermark`.
//! - `Start` (`start`): `Start`.
//! - `WorkSets` (`work-sets`): `WorkSets`; then `WorkBytes` (`work-bytes`) per set: `WorkBytes`.
//! - `RateCards` (`rate-cards`): `RateCards`, the stored bodies verbatim.
//! - `StoreSummary` (`store-summary`), `SummaryAt` (`summary`), `LatestSummary` (`latest-summary`):
//!   `Summary`.
//! - `InsertVerdict` (`insert-verdict`), `Verdict` (`verdict`): `Verdict`.
//! - `StorePayouts` (`store-payouts`), `PayoutRows` (`payouts`): `PayoutLines`.
//! - `RecordCommit` (`record-commit`), `CommitLanded` (`commit-landed`), `CommitAt` (`commit`):
//!   `Commit`.
//!
//! Any request may be answered `Refused`. `EpochSource::work` is two requests: the work sets
//! that tile the range, then each set's bytes in ranges of at most [`WORK_BYTES_MAX`], checked
//! and put together by [`super::tile`].

use sn46_types::epoch::{SUMMARY_BYTES_MAX, SUMMARY_LINES_MAX};
use sn46_types::ids::{Hotkey, RateVersion, Uid};
use sn46_types::units::{Owed, Units};

use super::WorkSet;
use crate::EpochError;
use crate::rates::RATE_FILE_BYTES_MAX;
use crate::source::{
    Commit, Earlier, PayoutLines, PayoutRow, Predecessor, RATE_CARDS_CITED_MAX, StoredSummary,
    Verdict, Watermark,
};

/// What every message starts with; the digit is the version of the wire.
const WIRE_MAGIC: &[u8; 8] = b"SN46LED1";
/// The HTTP method of every call.
pub const METHOD: &str = "POST";
/// How far a request's time may lie from the receiver's clock, either way.
pub const SKEW_MS_MAX: u64 = 60_000;
/// The most bytes of a work set one `WorkBytes` answer carries.
pub const WORK_BYTES_MAX: u32 = 4 * 1024 * 1024;
/// The most work sets one `WorkSets` answer lists: the epochs one close may cover.
pub const WORK_SETS_MAX: usize = 1_024;
/// The most non-empty work sets the boundary job lets one close of the reference validator read
/// (`boundary::CloseBudget`): far fewer than the endpoint lists, so that with the close's rows
/// they bound the requests its read makes ([`CLOSE_READ_REQUESTS_MAX`]).
pub const CLOSE_SETS_MAX: usize = 64;
/// The most requests `EpochSource::work` makes through the endpoint for a close the boundary job
/// bounded: the listing, then each set's bytes in ranges of [`WORK_BYTES_MAX`] ([`work_requests`]),
/// at most one partial range per set over the whole bytes of [`CLOSE_SETS_MAX`] sets of
/// [`super::WORK_ROWS_MAX`] rows together (151).
pub const CLOSE_READ_REQUESTS_MAX: usize = 1
    + CLOSE_SETS_MAX
    + (CLOSE_SETS_MAX * super::WORK_HEADER_LEN + super::WORK_ROWS_MAX * super::WORK_ROW_LEN)
        .div_ceil(WORK_BYTES_MAX as usize);
/// The calls a validator's signer or auditor makes in a minute besides reading a close's work:
/// its ticks' watermark and start, the cited cards, the store, the verdict, the payout lines,
/// the commit journal. A margin: a dozen are made.
const CALLS_BESIDE_READS_MAX: usize = 64;
/// The fewest requests a minute the endpoint must let one hotkey make: its signer's close and
/// its auditor's audit of it read the same work, in the same minute at worst, each with its
/// other calls. A close cut short by the limit is read again whole, so a whole close must fit in
/// one minute; it then goes through at the latest in the first minute it starts fresh in.
pub const REQUESTS_PER_MINUTE_MIN: usize = 2 * (CLOSE_READ_REQUESTS_MAX + CALLS_BESIDE_READS_MAX);
sn46_types::static_check!(CLOSE_SETS_MAX <= WORK_SETS_MAX, "a close reads no more than is listed");
sn46_types::static_check!(CLOSE_READ_REQUESTS_MAX == 151, "the request budget of one close");
/// The longest verdict reason, in bytes.
pub const REASON_BYTES_MAX: usize = 4_096;
/// The longest signature (ed25519: 64 bytes).
pub const SIGNATURE_BYTES_MAX: usize = 64;

/// The requests `EpochSource::work` makes through the endpoint to read `sets`: the listing, and
/// each set's bytes in ranges of at most [`WORK_BYTES_MAX`] (an empty set's header too).
pub fn work_requests(sets: &[WorkSet]) -> usize {
    let ranges = |set: &WorkSet| set.len.div_ceil(u64::from(WORK_BYTES_MAX));
    let ranges = sets.iter().fold(0u64, |sum, set| sum.saturating_add(ranges(set)));
    usize::try_from(ranges).unwrap_or(usize::MAX).saturating_add(1)
}

/// Why bytes are not a message, or a value does not make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("not a ledger endpoint message of this version")]
    Malformed,
    #[error("a field is longer, or a list has more entries, than the wire carries")]
    TooLarge,
}

/// Why control refused a request, as the adapter turns back into the source's error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The summary does not follow the start the ledger gives its epoch.
    NotTheStart,
    /// Other payout lines are stored for the epoch.
    OtherPayouts,
    /// The payout lines are not one per line of the validator's summary of the epoch.
    NotTheSettlement,
    /// More rate cards asked for than one close may cite.
    TooManyCards,
    /// A stored record does not read.
    Corrupt,
    /// A stored value, or the request, is out of range.
    Range,
    /// The ledger could not be reached; ask again.
    Unavailable,
}

impl Refusal {
    const ALL: [Self; 7] = [
        Self::NotTheStart,
        Self::OtherPayouts,
        Self::TooManyCards,
        Self::Corrupt,
        Self::Range,
        Self::Unavailable,
        Self::NotTheSettlement,
    ];

    const fn code(self) -> u8 {
        match self {
            Self::NotTheStart => 1,
            Self::OtherPayouts => 2,
            Self::TooManyCards => 3,
            Self::Corrupt => 4,
            Self::Range => 5,
            Self::Unavailable => 6,
            Self::NotTheSettlement => 7,
        }
    }

    fn from_code(code: u8) -> Result<Self, WireError> {
        Self::ALL.into_iter().find(|r| r.code() == code).ok_or(WireError::Malformed)
    }

    /// The refusal a source's error travels as.
    pub const fn of(error: &EpochError) -> Self {
        match error {
            EpochError::NotTheStart => Self::NotTheStart,
            EpochError::OtherPayouts => Self::OtherPayouts,
            EpochError::NotTheSettlement => Self::NotTheSettlement,
            EpochError::TooManyCards { .. } => Self::TooManyCards,
            EpochError::Corrupt(_) | EpochError::Rate(_) => Self::Corrupt,
            EpochError::Range(_) => Self::Range,
            _ => Self::Unavailable,
        }
    }

    /// The source's error for a refusal to a request that cited `cited` rate cards.
    pub fn error(self, cited: usize) -> EpochError {
        match self {
            Self::NotTheStart => EpochError::NotTheStart,
            Self::OtherPayouts => EpochError::OtherPayouts,
            Self::NotTheSettlement => EpochError::NotTheSettlement,
            Self::TooManyCards => EpochError::TooManyCards { cited },
            Self::Corrupt => {
                EpochError::Corrupt("the ledger endpoint read a record that is corrupt")
            }
            Self::Range => EpochError::Range("the ledger endpoint"),
            Self::Unavailable => EpochError::Ledger("the ledger endpoint could not read".into()),
        }
    }
}

/// A rate card as the ledger stores it: the rate file's bytes, read by the validator with
/// `Reading::Stored`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredCard {
    pub version: RateVersion,
    pub body: Vec<u8>,
}

/// A range of one work set's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkBytes {
    /// The epoch key of the work set.
    pub key: i64,
    /// Where `bytes` start in the set.
    pub offset: u64,
    pub bytes: Vec<u8>,
}

/// What a validator asks of the ledger endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Watermark {
        key: i64,
    },
    Start {
        key: i64,
    },
    /// The work sets that tile `(from_seq, to_seq]`.
    WorkSets {
        from_seq: u64,
        to_seq: u64,
    },
    /// At most `len` bytes ([`WORK_BYTES_MAX`]) of the work set of epoch `key` from `offset`.
    WorkBytes {
        key: i64,
        offset: u64,
        len: u32,
    },
    RateCards {
        versions: Vec<RateVersion>,
    },
    StoreSummary {
        summary: StoredSummary,
    },
    SummaryAt {
        key: i64,
    },
    LatestSummary,
    /// The auditor's key only. `at_ms` is when the auditor gave the verdict: chosen once, before
    /// the first try, and sent unchanged on every retry, so a retry is the same verdict and the
    /// time a try was signed at orders nothing. It is in the body, so under the signature.
    InsertVerdict {
        verdict: Verdict,
        at_ms: u64,
    },
    Verdict {
        key: i64,
        hash: [u8; 32],
    },
    StorePayouts {
        key: i64,
        summary_hash: [u8; 32],
        rows: Vec<PayoutRow>,
    },
    PayoutRows {
        key: i64,
    },
    RecordCommit {
        commit: Commit,
    },
    CommitLanded {
        key: i64,
        block: u64,
    },
    CommitAt {
        key: i64,
    },
}

/// What the ledger endpoint answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Refused(Refusal),
    Watermark(Option<Watermark>),
    Start(Option<Earlier>),
    /// Ascending by epoch. Empty for a range with work in it means no work set is recorded for
    /// it (epochs from before they were): such a close is not rebuilt through the endpoint.
    WorkSets(Vec<WorkSet>),
    WorkBytes(WorkBytes),
    /// Ascending by version; a version the ledger does not hold is left out.
    RateCards(Vec<StoredCard>),
    /// The stored summary: the first one, on a repeated write.
    Summary(Option<StoredSummary>),
    /// The latest verdict stored: after a write, the one written, or the one that stands when
    /// the written one was not newer.
    Verdict(Option<Verdict>),
    PayoutLines(PayoutLines),
    /// The journalled commit: the first one, and its first block, on a repeat.
    Commit(Option<Commit>),
}

/// The paths of the calls, in the order of [`Request`]'s variants.
pub const ROUTES: [&str; 15] = [
    "/v1/ledger/watermark",
    "/v1/ledger/start",
    "/v1/ledger/work-sets",
    "/v1/ledger/work-bytes",
    "/v1/ledger/rate-cards",
    "/v1/ledger/store-summary",
    "/v1/ledger/summary",
    "/v1/ledger/latest-summary",
    "/v1/ledger/insert-verdict",
    "/v1/ledger/verdict",
    "/v1/ledger/store-payouts",
    "/v1/ledger/payouts",
    "/v1/ledger/record-commit",
    "/v1/ledger/commit-landed",
    "/v1/ledger/commit",
];

/// The bytes a request's signature is over: `method|path|ts|body-hash`, the time in Unix
/// milliseconds and the SHA-256 of the body in lowercase hex. Sender and receiver both build
/// them here. `None` for a method or path that could not be told apart in them (a `|`, a space
/// or anything outside printable ASCII).
pub fn signing_bytes(method: &str, path: &str, ts_ms: u64, body: &[u8]) -> Option<Vec<u8>> {
    let plain =
        |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_graphic() && b != b'|');
    if !plain(method) || !plain(path) {
        return None;
    }
    let hash: String =
        sn46_hop::crypto::sha256(body).iter().map(|byte| format!("{byte:02x}")).collect();
    Some(format!("{method}|{path}|{ts_ms}|{hash}").into_bytes())
}

/// Whether a request signed at `ts_ms` is taken at `now_ms`: within [`SKEW_MS_MAX`], either way.
pub const fn timely(ts_ms: u64, now_ms: u64) -> bool {
    ts_ms.abs_diff(now_ms) <= SKEW_MS_MAX
}

/// Appends fields to a message.
struct Writer(Vec<u8>);

impl Writer {
    fn new(kind: u8) -> Self {
        let mut out = WIRE_MAGIC.to_vec();
        out.push(kind);
        Self(out)
    }
    fn raw(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    fn u64(&mut self, v: u64) {
        self.raw(&v.to_be_bytes());
    }
    fn key(&mut self, v: i64) {
        self.raw(&v.to_be_bytes());
    }
    fn flag(&mut self, v: bool) {
        self.0.push(u8::from(v));
    }
    fn count(&mut self, n: usize, max: usize) -> Result<(), WireError> {
        if n > max {
            return Err(WireError::TooLarge);
        }
        self.raw(&u32::try_from(n).map_err(|_| WireError::TooLarge)?.to_be_bytes());
        Ok(())
    }
    fn bytes(&mut self, bytes: &[u8], max: usize) -> Result<(), WireError> {
        self.count(bytes.len(), max)?;
        self.raw(bytes);
        Ok(())
    }
    /// A flag, then the value when there is one.
    fn option<T>(
        &mut self,
        value: Option<&T>,
        put: impl FnOnce(&mut Self, &T) -> Result<(), WireError>,
    ) -> Result<(), WireError> {
        self.flag(value.is_some());
        value.map_or(Ok(()), |value| put(self, value))
    }
}

/// Reads fields off the front of a message.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    /// A reader past the magic, and the message kind.
    fn open(bytes: &[u8]) -> Result<(Reader<'_>, u8), WireError> {
        let mut r = Reader(bytes);
        if &r.take::<8>()? != WIRE_MAGIC {
            return Err(WireError::Malformed);
        }
        let kind = r.u8()?;
        Ok((r, kind))
    }
    fn take<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let (head, rest) = self.0.split_first_chunk::<N>().ok_or(WireError::Malformed)?;
        self.0 = rest;
        Ok(*head)
    }
    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(u8::from_be_bytes(self.take()?))
    }
    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_be_bytes(self.take()?))
    }
    fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_be_bytes(self.take()?))
    }
    fn key(&mut self) -> Result<i64, WireError> {
        Ok(i64::from_be_bytes(self.take()?))
    }
    fn flag(&mut self) -> Result<bool, WireError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(WireError::Malformed),
        }
    }
    fn count(&mut self, max: usize) -> Result<usize, WireError> {
        let n = usize::try_from(self.u32()?).map_err(|_| WireError::TooLarge)?;
        if n > max { Err(WireError::TooLarge) } else { Ok(n) }
    }
    fn bytes(&mut self, max: usize) -> Result<Vec<u8>, WireError> {
        let n = self.count(max)?;
        let (head, rest) = self.0.split_at_checked(n).ok_or(WireError::Malformed)?;
        self.0 = rest;
        Ok(head.to_vec())
    }
    fn option<T>(
        &mut self,
        get: impl FnOnce(&mut Self) -> Result<T, WireError>,
    ) -> Result<Option<T>, WireError> {
        if self.flag()? { get(self).map(Some) } else { Ok(None) }
    }
    /// `count` entries, each read by `get`. Nothing is reserved up front: the bytes bound it.
    fn list<T>(
        &mut self,
        max: usize,
        mut get: impl FnMut(&mut Self) -> Result<T, WireError>,
    ) -> Result<Vec<T>, WireError> {
        let n = self.count(max)?;
        let mut out = Vec::new();
        for _ in 0..n {
            out.push(get(self)?);
        }
        Ok(out)
    }
    /// The message ends here.
    fn end<T>(&self, value: T) -> Result<T, WireError> {
        if self.0.is_empty() { Ok(value) } else { Err(WireError::Malformed) }
    }
}

fn put_watermark(w: &mut Writer, v: &Watermark) -> Result<(), WireError> {
    w.u64(v.to_seq);
    w.flag(v.work_recorded);
    Ok(())
}

fn get_watermark(r: &mut Reader<'_>) -> Result<Watermark, WireError> {
    Ok(Watermark { to_seq: r.u64()?, work_recorded: r.flag()? })
}

fn put_predecessor(w: &mut Writer, v: &Predecessor) -> Result<(), WireError> {
    w.raw(v.validator.public_key());
    w.key(v.key);
    w.raw(&v.hash);
    Ok(())
}

fn get_predecessor(r: &mut Reader<'_>) -> Result<Predecessor, WireError> {
    Ok(Predecessor {
        validator: Hotkey::from_public_key(r.take()?),
        key: r.key()?,
        hash: r.take()?,
    })
}

fn put_summary(w: &mut Writer, v: &StoredSummary) -> Result<(), WireError> {
    w.key(v.key);
    w.raw(&v.hash);
    w.option(v.previous.as_ref(), put_predecessor)?;
    w.bytes(&v.bytes, SUMMARY_BYTES_MAX)?;
    w.bytes(&v.signature, SIGNATURE_BYTES_MAX)
}

fn get_summary(r: &mut Reader<'_>) -> Result<StoredSummary, WireError> {
    Ok(StoredSummary {
        key: r.key()?,
        hash: r.take()?,
        previous: r.option(get_predecessor)?,
        bytes: r.bytes(SUMMARY_BYTES_MAX)?,
        signature: r.bytes(SIGNATURE_BYTES_MAX)?,
    })
}

fn put_row(w: &mut Writer, v: &PayoutRow) -> Result<(), WireError> {
    w.raw(&v.uid.get().to_be_bytes());
    w.raw(v.hotkey.public_key());
    w.u64(v.claim.units().get());
    w.u64(v.credited.get());
    w.u64(v.carried.units().get());
    w.u64(v.dust_written_off.units().get());
    w.option(v.idle_epochs.as_ref(), |w, idle| {
        w.raw(&idle.to_be_bytes());
        Ok(())
    })
}

fn get_row(r: &mut Reader<'_>) -> Result<PayoutRow, WireError> {
    let owed = |r: &mut Reader<'_>| Ok::<_, WireError>(Owed::new(Units::new(r.u64()?)));
    Ok(PayoutRow {
        uid: Uid::new(u16::from_be_bytes(r.take()?)),
        hotkey: Hotkey::from_public_key(r.take()?),
        claim: owed(r)?,
        credited: Units::new(r.u64()?),
        carried: owed(r)?,
        dust_written_off: owed(r)?,
        idle_epochs: r.option(Reader::u32)?,
    })
}

fn put_lines(w: &mut Writer, lines: &[([u8; 32], PayoutRow)]) -> Result<(), WireError> {
    w.count(lines.len(), SUMMARY_LINES_MAX)?;
    lines.iter().try_for_each(|(hash, row)| {
        w.raw(hash);
        put_row(w, row)
    })
}

fn get_lines(r: &mut Reader<'_>) -> Result<PayoutLines, WireError> {
    r.list(SUMMARY_LINES_MAX, |r| Ok((r.take()?, get_row(r)?)))
}

fn put_verdict(w: &mut Writer, v: &Verdict) -> Result<(), WireError> {
    w.key(v.key);
    w.raw(&v.hash);
    w.flag(v.ok);
    w.bytes(v.reason.as_bytes(), REASON_BYTES_MAX)?;
    w.bytes(&v.signature, SIGNATURE_BYTES_MAX)
}

fn get_verdict(r: &mut Reader<'_>) -> Result<Verdict, WireError> {
    Ok(Verdict {
        key: r.key()?,
        hash: r.take()?,
        ok: r.flag()?,
        reason: String::from_utf8(r.bytes(REASON_BYTES_MAX)?).map_err(|_| WireError::Malformed)?,
        signature: r.bytes(SIGNATURE_BYTES_MAX)?,
    })
}

fn put_commit(w: &mut Writer, v: &Commit) -> Result<(), WireError> {
    w.key(v.key);
    w.raw(&v.row_hash);
    w.u64(v.reveal_round);
    w.option(v.commit_block.as_ref(), |w, block| {
        w.u64(*block);
        Ok(())
    })
}

fn get_commit(r: &mut Reader<'_>) -> Result<Commit, WireError> {
    Ok(Commit {
        key: r.key()?,
        row_hash: r.take()?,
        reveal_round: r.u64()?,
        commit_block: r.option(Reader::u64)?,
    })
}

fn put_earlier(w: &mut Writer, v: &Earlier) -> Result<(), WireError> {
    w.raw(v.validator.public_key());
    put_summary(w, &v.summary)?;
    w.u64(v.to_seq);
    put_lines(w, &v.payouts)
}

fn get_earlier(r: &mut Reader<'_>) -> Result<Earlier, WireError> {
    Ok(Earlier {
        validator: Hotkey::from_public_key(r.take()?),
        summary: get_summary(r)?,
        to_seq: r.u64()?,
        payouts: get_lines(r)?,
    })
}

fn put_set(w: &mut Writer, v: &WorkSet) {
    w.key(v.key);
    w.u64(v.from_seq);
    w.u64(v.to_seq);
    w.u64(v.rows);
    w.raw(&v.sha256);
    w.u64(v.len);
}

fn get_set(r: &mut Reader<'_>) -> Result<WorkSet, WireError> {
    Ok(WorkSet {
        key: r.key()?,
        from_seq: r.u64()?,
        to_seq: r.u64()?,
        rows: r.u64()?,
        sha256: r.take()?,
        len: r.u64()?,
    })
}

impl Request {
    /// The message kind: the variant's place, from 1. Never reused, never renumbered.
    const fn kind(&self) -> u8 {
        match self {
            Self::Watermark { .. } => 1,
            Self::Start { .. } => 2,
            Self::WorkSets { .. } => 3,
            Self::WorkBytes { .. } => 4,
            Self::RateCards { .. } => 5,
            Self::StoreSummary { .. } => 6,
            Self::SummaryAt { .. } => 7,
            Self::LatestSummary => 8,
            Self::InsertVerdict { .. } => 9,
            Self::Verdict { .. } => 10,
            Self::StorePayouts { .. } => 11,
            Self::PayoutRows { .. } => 12,
            Self::RecordCommit { .. } => 13,
            Self::CommitLanded { .. } => 14,
            Self::CommitAt { .. } => 15,
        }
    }

    /// The path this request is posted to; a handler refuses one that arrives on another.
    pub fn route(&self) -> &'static str {
        ROUTES.get(usize::from(self.kind()).saturating_sub(1)).copied().unwrap_or_default()
    }

    /// Whether the auditor's key, and only it, may send this.
    pub const fn is_the_auditors(&self) -> bool {
        matches!(self, Self::InsertVerdict { .. })
    }

    /// The request's body. Refused when a field is past its bound, so what encodes decodes.
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut w = Writer::new(self.kind());
        match self {
            Self::Watermark { key }
            | Self::Start { key }
            | Self::SummaryAt { key }
            | Self::PayoutRows { key }
            | Self::CommitAt { key } => w.key(*key),
            Self::LatestSummary => {}
            Self::WorkSets { from_seq, to_seq } => {
                w.u64(*from_seq);
                w.u64(*to_seq);
            }
            Self::WorkBytes { key, offset, len } => {
                if *len > WORK_BYTES_MAX {
                    return Err(WireError::TooLarge);
                }
                w.key(*key);
                w.u64(*offset);
                w.raw(&len.to_be_bytes());
            }
            Self::RateCards { versions } => {
                w.count(versions.len(), RATE_CARDS_CITED_MAX)?;
                versions.iter().for_each(|version| w.raw(&version.get().to_be_bytes()));
            }
            Self::StoreSummary { summary } => put_summary(&mut w, summary)?,
            Self::InsertVerdict { verdict, at_ms } => {
                put_verdict(&mut w, verdict)?;
                w.u64(*at_ms);
            }
            Self::Verdict { key, hash } => {
                w.key(*key);
                w.raw(hash);
            }
            Self::StorePayouts { key, summary_hash, rows } => {
                w.key(*key);
                w.raw(summary_hash);
                w.count(rows.len(), SUMMARY_LINES_MAX)?;
                rows.iter().try_for_each(|row| put_row(&mut w, row))?;
            }
            Self::RecordCommit { commit } => put_commit(&mut w, commit)?,
            Self::CommitLanded { key, block } => {
                w.key(*key);
                w.u64(*block);
            }
        }
        Ok(w.0)
    }

    /// Reads a request's body. Strict, so what decodes encodes back to the same bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let (mut r, kind) = Reader::open(bytes)?;
        let request = match kind {
            1 => Self::Watermark { key: r.key()? },
            2 => Self::Start { key: r.key()? },
            3 => Self::WorkSets { from_seq: r.u64()?, to_seq: r.u64()? },
            4 => {
                let (key, offset, len) = (r.key()?, r.u64()?, r.u32()?);
                if len > WORK_BYTES_MAX {
                    return Err(WireError::TooLarge);
                }
                Self::WorkBytes { key, offset, len }
            }
            5 => {
                let version = |r: &mut Reader<'_>| r.u32().map(RateVersion::new);
                Self::RateCards { versions: r.list(RATE_CARDS_CITED_MAX, version)? }
            }
            6 => Self::StoreSummary { summary: get_summary(&mut r)? },
            7 => Self::SummaryAt { key: r.key()? },
            8 => Self::LatestSummary,
            9 => Self::InsertVerdict { verdict: get_verdict(&mut r)?, at_ms: r.u64()? },
            10 => Self::Verdict { key: r.key()?, hash: r.take()? },
            11 => Self::StorePayouts {
                key: r.key()?,
                summary_hash: r.take()?,
                rows: r.list(SUMMARY_LINES_MAX, get_row)?,
            },
            12 => Self::PayoutRows { key: r.key()? },
            13 => Self::RecordCommit { commit: get_commit(&mut r)? },
            14 => Self::CommitLanded { key: r.key()?, block: r.u64()? },
            15 => Self::CommitAt { key: r.key()? },
            _ => return Err(WireError::Malformed),
        };
        r.end(request)
    }

    /// Whether `answer` is of the kind this request is answered with (or a refusal).
    pub const fn is_answered_by(&self, answer: &Answer) -> bool {
        matches!(
            (self, answer),
            (_, Answer::Refused(_))
                | (Self::Watermark { .. }, Answer::Watermark(_))
                | (Self::Start { .. }, Answer::Start(_))
                | (Self::WorkSets { .. }, Answer::WorkSets(_))
                | (Self::WorkBytes { .. }, Answer::WorkBytes(_))
                | (Self::RateCards { .. }, Answer::RateCards(_))
                | (
                    Self::StoreSummary { .. } | Self::SummaryAt { .. } | Self::LatestSummary,
                    Answer::Summary(_),
                )
                | (Self::InsertVerdict { .. } | Self::Verdict { .. }, Answer::Verdict(_))
                | (Self::StorePayouts { .. } | Self::PayoutRows { .. }, Answer::PayoutLines(_))
                | (
                    Self::RecordCommit { .. } | Self::CommitLanded { .. } | Self::CommitAt { .. },
                    Answer::Commit(_),
                )
        )
    }
}

impl Answer {
    /// The message kind. Never reused, never renumbered.
    const fn kind(&self) -> u8 {
        match self {
            Self::Refused(_) => 64,
            Self::Watermark(_) => 65,
            Self::Start(_) => 66,
            Self::WorkSets(_) => 67,
            Self::WorkBytes(_) => 68,
            Self::RateCards(_) => 69,
            Self::Summary(_) => 70,
            Self::Verdict(_) => 71,
            Self::PayoutLines(_) => 72,
            Self::Commit(_) => 73,
        }
    }

    /// The response body. Refused when a field is past its bound, so what encodes decodes.
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut w = Writer::new(self.kind());
        match self {
            Self::Refused(refusal) => w.0.push(refusal.code()),
            Self::Watermark(found) => w.option(found.as_ref(), put_watermark)?,
            Self::Start(found) => w.option(found.as_ref(), put_earlier)?,
            Self::WorkSets(sets) => {
                w.count(sets.len(), WORK_SETS_MAX)?;
                sets.iter().for_each(|set| put_set(&mut w, set));
            }
            Self::WorkBytes(part) => {
                w.key(part.key);
                w.u64(part.offset);
                w.bytes(&part.bytes, WORK_BYTES_MAX as usize)?;
            }
            Self::RateCards(cards) => {
                w.count(cards.len(), RATE_CARDS_CITED_MAX)?;
                cards.iter().try_for_each(|card| {
                    w.raw(&card.version.get().to_be_bytes());
                    w.bytes(&card.body, RATE_FILE_BYTES_MAX)
                })?;
            }
            Self::Summary(found) => w.option(found.as_ref(), put_summary)?,
            Self::Verdict(found) => w.option(found.as_ref(), put_verdict)?,
            Self::PayoutLines(lines) => put_lines(&mut w, lines)?,
            Self::Commit(found) => w.option(found.as_ref(), put_commit)?,
        }
        Ok(w.0)
    }

    /// Reads a response body. Strict, so what decodes encodes back to the same bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let (mut r, kind) = Reader::open(bytes)?;
        let answer = match kind {
            64 => Self::Refused(Refusal::from_code(r.u8()?)?),
            65 => Self::Watermark(r.option(get_watermark)?),
            66 => Self::Start(r.option(get_earlier)?),
            67 => Self::WorkSets(r.list(WORK_SETS_MAX, get_set)?),
            68 => Self::WorkBytes(WorkBytes {
                key: r.key()?,
                offset: r.u64()?,
                bytes: r.bytes(WORK_BYTES_MAX as usize)?,
            }),
            69 => Self::RateCards(r.list(RATE_CARDS_CITED_MAX, |r| {
                let version = RateVersion::new(r.u32()?);
                Ok(StoredCard { version, body: r.bytes(RATE_FILE_BYTES_MAX)? })
            })?),
            70 => Self::Summary(r.option(get_summary)?),
            71 => Self::Verdict(r.option(get_verdict)?),
            72 => Self::PayoutLines(get_lines(&mut r)?),
            73 => Self::Commit(r.option(get_commit)?),
            _ => return Err(WireError::Malformed),
        };
        r.end(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inputs::Work;

    fn row(n: u8, idle: Option<u32>) -> PayoutRow {
        PayoutRow {
            uid: Uid::new(u16::from(n)),
            hotkey: Hotkey::from_public_key([n; 32]),
            claim: Owed::new(Units::new(900)),
            credited: Units::new(600),
            carried: Owed::new(Units::new(300)),
            dust_written_off: Owed::new(Units::new(u64::from(n))),
            idle_epochs: idle,
        }
    }

    fn summary(previous: Option<Predecessor>) -> StoredSummary {
        StoredSummary {
            key: 719,
            hash: [5; 32],
            previous,
            bytes: b"{\"miners\":[]}".to_vec(),
            signature: vec![9; 64],
        }
    }

    fn verdict() -> Verdict {
        Verdict {
            key: 719,
            hash: [5; 32],
            ok: false,
            reason: "owed: 3".into(),
            signature: vec![8; 64],
        }
    }

    fn requests() -> Vec<Request> {
        let named =
            Predecessor { validator: Hotkey::from_public_key([1; 32]), key: 359, hash: [4; 32] };
        let commit =
            Commit { key: 719, row_hash: [3; 32], reveal_round: 77, commit_block: Some(9) };
        vec![
            Request::Watermark { key: 719 },
            Request::Start { key: 719 },
            Request::WorkSets { from_seq: 3, to_seq: 9 },
            Request::WorkBytes { key: 719, offset: 4_194_304, len: WORK_BYTES_MAX },
            Request::RateCards { versions: vec![RateVersion::new(7), RateVersion::new(3)] },
            Request::StoreSummary { summary: summary(Some(named)) },
            Request::SummaryAt { key: -1 },
            Request::LatestSummary,
            Request::InsertVerdict { verdict: verdict(), at_ms: 1_765_000_000_123 },
            Request::Verdict { key: 719, hash: [5; 32] },
            Request::StorePayouts {
                key: 719,
                summary_hash: [5; 32],
                rows: vec![row(1, Some(2)), row(2, None)],
            },
            Request::PayoutRows { key: 719 },
            Request::RecordCommit { commit: Commit { commit_block: None, ..commit } },
            Request::CommitLanded { key: 719, block: 1_234 },
            Request::CommitAt { key: 719 },
        ]
    }

    fn answers() -> Vec<Answer> {
        let earlier = Earlier {
            validator: Hotkey::from_public_key([1; 32]),
            summary: summary(None),
            to_seq: 9,
            payouts: vec![([5; 32], row(1, Some(0))), ([5; 32], row(2, None))],
        };
        let set = WorkSet { key: 719, from_seq: 3, to_seq: 9, rows: 6, sha256: [7; 32], len: 552 };
        let card = StoredCard { version: RateVersion::new(3), body: b"version = 3\n".to_vec() };
        let commit =
            Commit { key: 719, row_hash: [3; 32], reveal_round: 77, commit_block: Some(9) };
        let mut all: Vec<Answer> = Refusal::ALL.into_iter().map(Answer::Refused).collect();
        all.extend([
            Answer::Watermark(None),
            Answer::Watermark(Some(Watermark { to_seq: 9, work_recorded: true })),
            Answer::Start(None),
            Answer::Start(Some(earlier.clone())),
            Answer::WorkSets(vec![]),
            Answer::WorkSets(vec![set, WorkSet { key: 1_079, from_seq: 9, ..set }]),
            Answer::WorkBytes(WorkBytes { key: 719, offset: 12, bytes: vec![1, 2, 3] }),
            Answer::RateCards(vec![card]),
            Answer::Summary(None),
            Answer::Summary(Some(earlier.summary)),
            Answer::Verdict(None),
            Answer::Verdict(Some(verdict())),
            Answer::PayoutLines(earlier.payouts),
            Answer::Commit(None),
            Answer::Commit(Some(commit)),
        ]);
        all
    }

    #[test]
    fn every_request_round_trips_on_its_own_route() {
        let all = requests();
        assert_eq!(all.len(), ROUTES.len(), "one of every kind");
        for (request, route) in all.iter().zip(ROUTES) {
            let bytes = request.encode().unwrap();
            assert_eq!(Request::decode(&bytes).as_ref(), Ok(request));
            assert_eq!(request.route(), route);
            assert!(route.starts_with("/v1/ledger/"));
            assert_eq!(request.is_the_auditors(), route.ends_with("/insert-verdict"));
            assert!(Answer::decode(&bytes).is_err(), "a request is not an answer");
        }
        let mut routes = ROUTES.to_vec();
        routes.sort_unstable();
        routes.dedup();
        assert_eq!(routes.len(), ROUTES.len(), "a route per request");
    }

    #[test]
    fn every_answer_round_trips_and_answers_its_requests() {
        let (requests, answers) = (requests(), answers());
        for answer in &answers {
            let bytes = answer.encode().unwrap();
            assert_eq!(Answer::decode(&bytes).as_ref(), Ok(answer));
            assert!(Request::decode(&bytes).is_err(), "an answer is not a request");
        }
        // Each request is answered by a refusal or by exactly one kind of answer.
        for request in &requests {
            let kinds: std::collections::BTreeSet<u8> = answers
                .iter()
                .filter(|answer| request.is_answered_by(answer))
                .map(Answer::kind)
                .collect();
            assert_eq!(kinds.len(), 2, "{request:?}");
            assert!(kinds.contains(&Answer::Refused(Refusal::Range).kind()));
        }
    }

    #[test]
    fn a_message_has_one_encoding_and_nothing_after_it() {
        let requests = requests().into_iter().map(|r| r.encode().unwrap());
        let answers = answers().into_iter().map(|a| a.encode().unwrap());
        for bytes in requests.chain(answers) {
            let reads = |b: &[u8]| Request::decode(b).is_ok() || Answer::decode(b).is_ok();
            assert!(reads(&bytes));
            for cut in 0..bytes.len() {
                assert!(!reads(&bytes[..cut]), "cut at {cut} of {}", bytes.len());
            }
            let mut longer = bytes.clone();
            longer.push(0);
            assert!(!reads(&longer), "a byte after the message");
            let mut other_version = bytes.clone();
            other_version[7] = b'2';
            assert!(!reads(&other_version));
        }
        // A flag is 0 or 1: any other byte is not another spelling of true.
        let mut found = Answer::Watermark(None).encode().unwrap();
        *found.last_mut().unwrap() = 2;
        assert_eq!(Answer::decode(&found), Err(WireError::Malformed));
        let judged = Request::InsertVerdict { verdict: verdict(), at_ms: 7 };
        let mut invalid = judged.encode().unwrap();
        let reason = invalid.len() - 8 - 64 - 4 - 1;
        invalid[reason] = 0xff;
        assert_eq!(Request::decode(&invalid), Err(WireError::Malformed), "a reason is UTF-8");
        assert_eq!(
            Request::decode(&[WIRE_MAGIC.as_slice(), &[0]].concat()),
            Err(WireError::Malformed)
        );
        assert_eq!(
            Answer::decode(&[WIRE_MAGIC.as_slice(), &[64, 0]].concat()),
            Err(WireError::Malformed)
        );
    }

    /// A verdict's time is the auditor's, in the bytes its request is signed over: the same
    /// verdict sent again is the same body, whenever the try is signed, and another time is
    /// another body.
    #[test]
    fn a_verdict_carries_its_own_time_under_the_signature() {
        let at = |at_ms| Request::InsertVerdict { verdict: verdict(), at_ms }.encode().unwrap();
        assert_eq!(at(1_000), at(1_000));
        assert_ne!(at(1_000), at(1_001));
        let path = Request::InsertVerdict { verdict: verdict(), at_ms: 1_000 }.route();
        let first_try = signing_bytes(METHOD, path, 5_000, &at(1_000)).unwrap();
        let retry = signing_bytes(METHOD, path, 9_000, &at(1_000)).unwrap();
        let later_audit = signing_bytes(METHOD, path, 9_000, &at(1_001)).unwrap();
        assert_ne!(first_try, retry, "each try is signed at its own time");
        assert_ne!(retry, later_audit, "and over the verdict's");
        let Ok(Request::InsertVerdict { at_ms, .. }) = Request::decode(&at(1_000)) else {
            panic!("a verdict request");
        };
        assert_eq!(at_ms, 1_000);
    }

    #[test]
    fn every_list_and_byte_string_is_bounded_both_ways() {
        let too_large = Err(WireError::TooLarge);
        let versions = vec![RateVersion::new(1); RATE_CARDS_CITED_MAX + 1];
        assert_eq!(Request::RateCards { versions: versions.clone() }.encode(), too_large);
        let within = Request::RateCards { versions: versions[1..].to_vec() };
        let mut bytes = within.encode().unwrap();
        assert_eq!(Request::decode(&bytes), Ok(within));
        // The same bytes claiming one more entry, with its bytes there.
        let count = u32::try_from(RATE_CARDS_CITED_MAX + 1).unwrap();
        bytes[9..13].copy_from_slice(&count.to_be_bytes());
        bytes.extend_from_slice(&[0; 4]);
        assert_eq!(Request::decode(&bytes), Err(WireError::TooLarge));
        let wide = Request::WorkBytes { key: 1, offset: 0, len: WORK_BYTES_MAX + 1 };
        assert_eq!(wide.encode(), too_large);
        let mut bytes = Request::WorkBytes { key: 1, offset: 0, len: 1 }.encode().unwrap();
        let len = bytes.len() - 4;
        bytes[len..].copy_from_slice(&(WORK_BYTES_MAX + 1).to_be_bytes());
        assert_eq!(Request::decode(&bytes), Err(WireError::TooLarge));
        let long = Verdict { reason: "x".repeat(REASON_BYTES_MAX + 1), ..verdict() };
        assert_eq!(Answer::Verdict(Some(long.clone())).encode(), too_large);
        assert_eq!(Request::InsertVerdict { verdict: long, at_ms: 7 }.encode(), too_large);
        let signed = StoredSummary { signature: vec![0; SIGNATURE_BYTES_MAX + 1], ..summary(None) };
        assert_eq!(Answer::Summary(Some(signed)).encode(), too_large);
        let rows = vec![row(1, None); SUMMARY_LINES_MAX + 1];
        let payouts = Request::StorePayouts { key: 1, summary_hash: [0; 32], rows };
        assert_eq!(payouts.encode(), too_large);
        let bytes = vec![0; WORK_BYTES_MAX as usize + 1];
        assert_eq!(Answer::WorkBytes(WorkBytes { key: 1, offset: 0, bytes }).encode(), too_large);
        let body = vec![b'#'; RATE_FILE_BYTES_MAX + 1];
        let card = StoredCard { version: RateVersion::new(1), body };
        assert_eq!(Answer::RateCards(vec![card]).encode(), too_large);
        let set = WorkSet { key: 1, from_seq: 0, to_seq: 0, rows: 0, sha256: [0; 32], len: 12 };
        assert_eq!(Answer::WorkSets(vec![set; WORK_SETS_MAX + 1]).encode(), too_large);
    }

    #[test]
    fn a_request_is_signed_over_method_path_time_and_body_hash_within_a_minute() {
        let body = Request::LatestSummary.encode().unwrap();
        let signed =
            signing_bytes(METHOD, Request::LatestSummary.route(), 1_800_000_000_000, &body);
        let hash: String =
            sn46_hop::crypto::sha256(&body).iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hash.len(), 64);
        let expected = format!("POST|/v1/ledger/latest-summary|1800000000000|{hash}");
        assert_eq!(signed, Some(expected.into_bytes()));
        // Another method, path, time or body is another message.
        let other = |m: &str, p: &str, ts: u64, b: &[u8]| signing_bytes(m, p, ts, b) != signed;
        let path = "/v1/ledger/latest-summary";
        assert!(other("GET", path, 1_800_000_000_000, &body));
        assert!(other(METHOD, "/v1/ledger/summary", 1_800_000_000_000, &body));
        assert!(other(METHOD, path, 1_800_000_000_001, &body));
        assert!(other(METHOD, path, 1_800_000_000_000, b""));
        // Nothing that could move a field's edge is signed.
        for (method, path) in
            [("PO|ST", path), (METHOD, "/v1/ledger/a|b"), ("", path), (METHOD, "")]
        {
            assert_eq!(signing_bytes(method, path, 1, &body), None);
        }
        assert_eq!(signing_bytes(METHOD, "/v1/ledger/a b", 1, &body), None);
        assert_eq!(signing_bytes(METHOD, "/v1/ledger/\u{e9}", 1, &body), None);
        // Sixty seconds either way, to the millisecond.
        let now = 1_800_000_000_000;
        assert!(timely(now, now) && timely(now - 60_000, now) && timely(now + 60_000, now));
        assert!(!timely(now - 60_001, now) && !timely(now + 60_001, now));
        assert!(!timely(0, now) && !timely(u64::MAX, now) && timely(0, 60_000));
    }

    #[test]
    fn a_refusal_travels_as_the_sources_own_error() {
        let cited = RATE_CARDS_CITED_MAX + 1;
        for error in
            [EpochError::NotTheStart, EpochError::OtherPayouts, EpochError::TooManyCards { cited }]
        {
            assert_eq!(Refusal::of(&error).error(cited), error, "the adapter gives the same value");
        }
        assert_eq!(Refusal::of(&EpochError::Corrupt("x")), Refusal::Corrupt);
        assert_eq!(Refusal::of(&EpochError::Range("x")), Refusal::Range);
        assert_eq!(Refusal::of(&EpochError::Ledger("x".into())), Refusal::Unavailable);
        assert!(matches!(Refusal::Unavailable.error(0), EpochError::Ledger(_)));
        let mut codes: Vec<u8> = Refusal::ALL.iter().map(|r| r.code()).collect();
        codes.dedup();
        assert_eq!(codes, [1, 2, 3, 4, 5, 6, 7]);
    }

    /// Every field of everything an answer can carry, named by taking each value apart with no
    /// `..`: a field added to any of them does not compile here until it is listed. The work
    /// set's rows (`feed::Work`) are listed with them. No customer, API key or request is among
    /// them: `key` is an epoch's key (its last block), `hotkey` and `validator` are chain keys.
    #[test]
    fn no_answer_carries_a_customer_a_key_id_or_a_request() {
        let mut fields: Vec<&str> = Vec::new();
        let mut name = |names: &[&'static str]| fields.extend_from_slice(names);
        let summary = |s: StoredSummary, name: &mut dyn FnMut(&[&'static str])| {
            let StoredSummary { key: _, hash: _, previous, bytes: _, signature: _ } = s;
            name(&["key", "hash", "previous", "bytes", "signature"]);
            if let Some(Predecessor { validator: _, key: _, hash: _ }) = previous {
                name(&["validator", "key", "hash"]);
            }
        };
        let lines = |lines: PayoutLines, name: &mut dyn FnMut(&[&'static str])| {
            for (_summary_hash, row) in lines {
                let PayoutRow {
                    uid: _,
                    hotkey: _,
                    claim: _,
                    credited: _,
                    carried: _,
                    dust_written_off: _,
                    idle_epochs: _,
                } = row;
                name(&["summary_hash", "uid", "hotkey", "claim", "credited", "carried"]);
                name(&["dust_written_off", "idle_epochs"]);
            }
        };
        for answer in answers() {
            match answer {
                Answer::Refused(_) => name(&["refusal"]),
                Answer::Watermark(found) => {
                    if let Some(Watermark { to_seq: _, work_recorded: _ }) = found {
                        name(&["to_seq", "work_recorded"]);
                    }
                }
                Answer::Start(found) => {
                    if let Some(Earlier { validator: _, summary: s, to_seq: _, payouts }) = found {
                        name(&["validator", "summary", "to_seq", "payouts"]);
                        summary(s, &mut name);
                        lines(payouts, &mut name);
                    }
                }
                Answer::WorkSets(sets) => {
                    for WorkSet { key: _, from_seq: _, to_seq: _, rows: _, sha256: _, len: _ } in
                        sets
                    {
                        name(&["key", "from_seq", "to_seq", "rows", "sha256", "len"]);
                    }
                }
                Answer::WorkBytes(WorkBytes { key: _, offset: _, bytes: _ }) => {
                    name(&["key", "offset", "bytes"]);
                }
                Answer::RateCards(cards) => {
                    for StoredCard { version: _, body: _ } in cards {
                        name(&["version", "body"]);
                    }
                }
                Answer::Summary(found) => found.into_iter().for_each(|s| summary(s, &mut name)),
                Answer::Verdict(found) => {
                    if let Some(Verdict { key: _, hash: _, ok: _, reason: _, signature: _ }) = found
                    {
                        name(&["key", "hash", "ok", "reason", "signature"]);
                    }
                }
                Answer::PayoutLines(found) => lines(found, &mut name),
                Answer::Commit(found) => {
                    if let Some(Commit { key: _, row_hash: _, reveal_round: _, commit_block: _ }) =
                        found
                    {
                        name(&["key", "row_hash", "reveal_round", "commit_block"]);
                    }
                }
            }
        }
        // What `WorkBytes` carries, row by row.
        let work = |w: Work| {
            let Work {
                hotkey: _,
                uid: _,
                model: _,
                rate: _,
                tokens: _,
                owed: _,
                provider: _,
                speed: _,
                pays: _,
                expected_cached: _,
            } = w;
            ["hotkey", "uid", "model", "rate", "tokens", "owed", "provider", "speed", "pays"]
        };
        let _: fn(Work) -> [&'static str; 9] = work;
        name(&["hotkey", "uid", "model", "rate", "tokens", "owed", "provider", "speed", "pays"]);
        name(&["expected_cached"]);
        fields.sort_unstable();
        fields.dedup();
        let expected = [
            "body",
            "bytes",
            "carried",
            "claim",
            "commit_block",
            "credited",
            "dust_written_off",
            "expected_cached",
            "from_seq",
            "hash",
            "hotkey",
            "idle_epochs",
            "key",
            "len",
            "model",
            "offset",
            "ok",
            "owed",
            "payouts",
            "pays",
            "previous",
            "provider",
            "rate",
            "reason",
            "refusal",
            "reveal_round",
            "row_hash",
            "rows",
            "sha256",
            "signature",
            "speed",
            "summary",
            "summary_hash",
            "to_seq",
            "tokens",
            "uid",
            "validator",
            "version",
            "work_recorded",
        ];
        assert_eq!(fields, expected);
        for field in fields {
            for private in ["customer", "caller", "request", "key_id", "api", "wallet", "email"] {
                assert!(!field.contains(private), "{field}");
            }
        }
    }
}
