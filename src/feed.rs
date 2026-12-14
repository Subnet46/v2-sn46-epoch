//! The work set as the ledger endpoint carries it (ADR 0026): the miner side of the settlements
//! between two watermarks, in journal order, in one fixed encoding.
//!
//! A row is today's whole [`Work`], everything `inputs` folds and the auditor recomputes owed
//! from: hotkey, UID, model, rate version, the four token counts, owed, provider, speed step,
//! whether the outcome pays, and the expected cached tokens. Records that owe nothing are rows
//! like any other: the auditor recomputes each, so one that should owe and says 0 is found. No
//! customer, key or request id is in it.
//!
//! The work hash a summary carries (`EpochSummary::work`) is the SHA-256 of [`encode_work`] over
//! the rows its close read, so it does not depend on how an endpoint split them, and two
//! validators closing one range agree on it. The encoding is canonical: bytes that decode encode
//! back to themselves.

pub mod wire;

use sn46_types::ids::{Hotkey, Model, Provider, RateVersion, Uid};
use sn46_types::routing::SpeedStep;
use sn46_types::units::{Owed, TokenCounts, Tokens, Units};

use crate::EpochError;
use crate::inputs::Work;

/// Bytes of one row: hotkey, UID, model, rate version, the four token counts, owed, provider,
/// speed step, pays, expected cached tokens. Integers are big-endian.
pub const WORK_ROW_LEN: usize = 32 + 2 + 1 + 4 + 4 * 8 + 8 + 1 + 1 + 1 + 8;
/// What a work document starts with; the digit is the version of the row layout.
const WORK_MAGIC: &[u8; 8] = b"SN46WRK1";
/// Bytes before the rows: the magic and the row count.
pub const WORK_HEADER_LEN: usize = 8 + 4;
/// The most rows one work set holds: far above an epoch's work at the scale we size for (about
/// 2,000 requests a minute for six hours is 720,000), with room for a backlog of five epochs.
pub const WORK_ROWS_MAX: usize = 4_000_000;

sn46_types::static_check!(WORK_ROW_LEN == 90, "the row layout is fixed: a change is a new magic");
sn46_types::static_check!(WORK_ROWS_MAX <= u32::MAX as usize, "the row count is 32 bits");

/// Why bytes are not a work set, or rows do not make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FeedError {
    #[error("not a work document")]
    Malformed,
    #[error("more work rows than a work set holds")]
    TooMany,
    #[error("a work row names a model, provider or speed step this build does not know")]
    UnknownCode,
    #[error("a work row's token counts are impossible")]
    Tokens,
    #[error("a work row's pays flag is neither 0 nor 1")]
    Flag,
}

/// The speed step's number in a row. Never reused, never renumbered.
const fn speed_code(speed: Option<SpeedStep>) -> u8 {
    match speed {
        None => 0,
        Some(SpeedStep::Half) => 1,
        Some(SpeedStep::ThreeQuarters) => 2,
        Some(SpeedStep::One) => 3,
        Some(SpeedStep::OneAndAQuarter) => 4,
        Some(SpeedStep::OneAndAHalf) => 5,
    }
}

const fn speed_of(code: u8) -> Result<Option<SpeedStep>, FeedError> {
    match code {
        0 => Ok(None),
        1 => Ok(Some(SpeedStep::Half)),
        2 => Ok(Some(SpeedStep::ThreeQuarters)),
        3 => Ok(Some(SpeedStep::One)),
        4 => Ok(Some(SpeedStep::OneAndAQuarter)),
        5 => Ok(Some(SpeedStep::OneAndAHalf)),
        _ => Err(FeedError::UnknownCode),
    }
}

fn encode_row(w: &Work, out: &mut Vec<u8>) {
    let before = out.len();
    let t = TokenCounts::from(w.tokens);
    out.extend_from_slice(w.hotkey.public_key());
    out.extend_from_slice(&w.uid.get().to_be_bytes());
    out.push(w.model.code());
    out.extend_from_slice(&w.rate.get().to_be_bytes());
    for count in [t.prompt, t.cached, t.completion, t.reasoning] {
        out.extend_from_slice(&count.to_be_bytes());
    }
    out.extend_from_slice(&w.owed.units().get().to_be_bytes());
    out.push(w.provider.code());
    out.push(speed_code(w.speed));
    out.push(u8::from(w.pays));
    out.extend_from_slice(&w.expected_cached.to_be_bytes());
    debug_assert_eq!(out.len().saturating_sub(before), WORK_ROW_LEN);
}

/// Reads fixed-size fields off the front of a document.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], FeedError> {
        let (head, rest) = self.0.split_first_chunk::<N>().ok_or(FeedError::Malformed)?;
        self.0 = rest;
        Ok(*head)
    }
    fn u64(&mut self) -> Result<u64, FeedError> {
        Ok(u64::from_be_bytes(self.take()?))
    }
    fn u8(&mut self) -> Result<u8, FeedError> {
        Ok(u8::from_be_bytes(self.take()?))
    }
    const fn rest(&self) -> &'a [u8] {
        self.0
    }
}

fn decode_row(bytes: &[u8; WORK_ROW_LEN]) -> Result<Work, FeedError> {
    let mut r = Reader(bytes);
    let hotkey = Hotkey::from_public_key(r.take()?);
    let uid = Uid::new(u16::from_be_bytes(r.take()?));
    let model = Model::from_code(r.u8()?).ok_or(FeedError::UnknownCode)?;
    let rate = RateVersion::new(u32::from_be_bytes(r.take()?));
    let counts = TokenCounts {
        prompt: r.u64()?,
        cached: r.u64()?,
        completion: r.u64()?,
        reasoning: r.u64()?,
    };
    let tokens = Tokens::new(counts).map_err(|_| FeedError::Tokens)?;
    let owed = Owed::new(Units::new(r.u64()?));
    let provider = Provider::from_code(r.u8()?).ok_or(FeedError::UnknownCode)?;
    let speed = speed_of(r.u8()?)?;
    let pays = match r.u8()? {
        0 => false,
        1 => true,
        _ => return Err(FeedError::Flag),
    };
    let expected_cached = r.u64()?;
    debug_assert!(r.rest().is_empty(), "a row is read whole");
    Ok(Work { hotkey, uid, model, rate, tokens, owed, provider, speed, pays, expected_cached })
}

/// The one encoding of a work set: the magic, the row count, the rows in journal order.
pub fn encode_work(rows: &[Work]) -> Result<Vec<u8>, FeedError> {
    if rows.len() > WORK_ROWS_MAX {
        return Err(FeedError::TooMany);
    }
    let count = u32::try_from(rows.len()).map_err(|_| FeedError::TooMany)?;
    let len = WORK_HEADER_LEN.saturating_add(rows.len().saturating_mul(WORK_ROW_LEN));
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(WORK_MAGIC);
    out.extend_from_slice(&count.to_be_bytes());
    for row in rows {
        encode_row(row, &mut out);
    }
    debug_assert_eq!(out.len(), len);
    Ok(out)
}

/// Reads a work set. Strict: the count matches the bytes exactly, every code is known, every
/// flag is 0 or 1, so what decodes encodes back to the same bytes.
pub fn decode_work(bytes: &[u8]) -> Result<Vec<Work>, FeedError> {
    let mut r = Reader(bytes);
    if &r.take::<8>()? != WORK_MAGIC {
        return Err(FeedError::Malformed);
    }
    let count = usize::try_from(u32::from_be_bytes(r.take()?)).map_err(|_| FeedError::TooMany)?;
    if count > WORK_ROWS_MAX {
        return Err(FeedError::TooMany);
    }
    let (rows, loose) = r.rest().as_chunks::<WORK_ROW_LEN>();
    if !loose.is_empty() || rows.len() != count {
        return Err(FeedError::Malformed);
    }
    let work = rows.iter().map(decode_row).collect::<Result<Vec<Work>, FeedError>>()?;
    debug_assert_eq!(work.len(), count);
    Ok(work)
}

/// The work hash a summary carries: SHA-256 of the rows' one encoding.
pub fn work_hash(rows: &[Work]) -> Result<[u8; 32], FeedError> {
    Ok(sn46_hop::crypto::sha256(&encode_work(rows)?))
}

/// One recorded work set, without its bytes: the settlements in `(from_seq, to_seq]`, built once
/// by control when it records the epoch's watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkSet {
    /// The epoch key the set was recorded for.
    pub key: i64,
    pub from_seq: u64,
    pub to_seq: u64,
    /// How many rows its bytes hold.
    pub rows: u64,
    /// SHA-256 of its bytes.
    pub sha256: [u8; 32],
    /// How many bytes it is.
    pub len: u64,
}

/// The work of the work sets `sets` (ascending by epoch, each with its bytes), which must tile
/// `(from_seq, to_seq]` and each match its hash, length and row count. Whoever reads work sets,
/// from Postgres or through the endpoint, reads them through here.
pub fn tile(
    sets: &[(WorkSet, Vec<u8>)],
    from_seq: u64,
    to_seq: u64,
) -> Result<Vec<Work>, EpochError> {
    let mut work = Vec::new();
    let mut covered = from_seq;
    for (set, bytes) in sets {
        if set.from_seq != covered || set.to_seq < set.from_seq {
            return Err(EpochError::Corrupt("the work sets do not tile the range of the close"));
        }
        let whole = u64::try_from(bytes.len()).ok() == Some(set.len);
        if !whole || sn46_hop::crypto::sha256(bytes) != set.sha256 {
            return Err(EpochError::Corrupt("a work set does not match its hash"));
        }
        let rows =
            decode_work(bytes).map_err(|_| EpochError::Corrupt("a work set does not read"))?;
        if u64::try_from(rows.len()).ok() != Some(set.rows) {
            return Err(EpochError::Corrupt("a work set does not hold the rows it states"));
        }
        if work.len().saturating_add(rows.len()) > WORK_ROWS_MAX {
            return Err(EpochError::Range("more settlements in one close than it reads"));
        }
        work.extend(rows);
        covered = set.to_seq;
    }
    if covered != to_seq {
        return Err(EpochError::Corrupt("the work sets do not tile the range of the close"));
    }
    Ok(work)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(n: u8) -> Work {
        Work {
            hotkey: Hotkey::from_public_key([n; 32]),
            uid: Uid::new(u16::from(n)),
            model: Model::DeepSeekV41Flash,
            rate: RateVersion::new(3),
            tokens: Tokens::new(TokenCounts { prompt: 9, cached: 2, completion: 4, reasoning: 1 })
                .unwrap(),
            owed: Owed::new(Units::new(u64::from(n) * 1_000)),
            provider: Provider::Surplus,
            speed: None,
            pays: true,
            expected_cached: 0,
        }
    }

    #[test]
    fn work_rows_round_trip_and_hash_their_one_encoding() {
        let rows = vec![
            row(1),
            Work { speed: Some(SpeedStep::OneAndAHalf), expected_cached: 7, ..row(2) },
            Work { speed: Some(SpeedStep::Half), ..row(1) },
        ];
        let bytes = encode_work(&rows).unwrap();
        assert_eq!(bytes.len(), WORK_HEADER_LEN + 3 * WORK_ROW_LEN);
        assert_eq!(decode_work(&bytes), Ok(rows.clone()));
        assert_eq!(work_hash(&rows), Ok(sn46_hop::crypto::sha256(&bytes)));
        let mut other = rows.clone();
        other.swap(0, 1);
        assert_ne!(work_hash(&other), work_hash(&rows), "journal order is part of the work");
        assert_eq!(decode_work(&encode_work(&[]).unwrap()), Ok(vec![]));
        assert_ne!(work_hash(&[]), work_hash(&rows[..1]));
    }

    /// Every field of `Work` is in the row: changing any one changes the bytes and the hash, and
    /// reads back. (A field added to `Work` does not compile until `decode_row` names it.)
    #[test]
    fn every_field_of_a_work_row_is_carried() {
        let base = row(1);
        let tokens2 =
            Tokens::new(TokenCounts { prompt: 9, cached: 3, completion: 4, reasoning: 1 });
        let changed = [
            Work { hotkey: Hotkey::from_public_key([8; 32]), ..base },
            Work { uid: Uid::new(base.uid.get() + 1), ..base },
            Work { model: Model::Qwen38_27b, ..base },
            Work { rate: RateVersion::new(base.rate.get() + 1), ..base },
            Work { tokens: tokens2.unwrap(), ..base },
            Work { owed: Owed::new(Units::new(base.owed.units().get() + 1)), ..base },
            Work { provider: Provider::Engy, ..base },
            Work { speed: Some(SpeedStep::One), ..base },
            Work { pays: !base.pays, ..base },
            Work { expected_cached: base.expected_cached + 5, ..base },
        ];
        for other in changed {
            assert_ne!(other, base);
            assert_ne!(work_hash(&[other]), work_hash(&[base]), "{other:?}");
            assert_eq!(decode_work(&encode_work(&[other]).unwrap()), Ok(vec![other]));
        }
    }

    #[test]
    fn a_zero_owed_payable_record_is_a_row_the_auditor_still_recomputes() {
        use sn46_types::units::{PerToken, Rate, RateCard};
        // A record whose outcome pays and whose owed says 0: the fault the auditor looks for.
        let unpaid = Work { owed: Owed::ZERO, pays: true, ..row(1) };
        // A miner-side cut: it does not pay, and rightly owes 0.
        let cut = Work { owed: Owed::ZERO, pays: false, ..row(1) };
        let set = [unpaid, cut, row(2)];
        let carried = decode_work(&encode_work(&set).unwrap()).unwrap();
        assert_eq!(carried, set, "rows that owe nothing are kept, with their pays flag");
        assert_ne!(work_hash(&[unpaid]), work_hash(&[cut]), "the flag is part of the work");
        assert_ne!(work_hash(&set), work_hash(&set[2..]), "leaving them out is other work");
        let rate = Rate::new(PerToken { prompt: 3_000, cached: 60, completion: 12_000 }).unwrap();
        let price = Rate::new(PerToken { prompt: 3_300, cached: 66, completion: 13_200 }).unwrap();
        let card = RateCard::new(RateVersion::new(3), Model::DeepSeekV41Flash, price, rate);
        let found = crate::inputs::owed_mismatch(&carried, &[card.unwrap()]).unwrap();
        assert_eq!(found.index, 0, "the payable record that says 0 is found through the feed");
        assert!(crate::inputs::owed_mismatch(&carried[1..2], &[card.unwrap()]).is_none());
    }

    #[test]
    fn a_four_model_set_keeps_each_rows_model_rate_and_expected_cache() {
        let mut set: Vec<Work> = Model::ALL
            .iter()
            .zip(1u32..)
            .map(|(model, n)| Work {
                model: *model,
                rate: RateVersion::new(n),
                expected_cached: u64::from(n),
                provider: Provider::Engy,
                ..row(3)
            })
            .collect();
        set.reverse(); // the ledger's order is not the summary's
        let bytes = encode_work(&set).unwrap();
        let read = decode_work(&bytes).unwrap();
        assert_eq!(read, set);
        let models: Vec<Model> = read.iter().rev().map(|w| w.model).collect();
        assert_eq!(models, Model::ALL.to_vec());
        assert_eq!(encode_work(&read).unwrap(), bytes, "canonical: it encodes back to its bytes");
        // The same lines per miner whether the rows came from the journal or through the feed.
        let through = crate::inputs::miner_inputs(&read, &[]).unwrap();
        assert_eq!(through, crate::inputs::miner_inputs(&set, &[]).unwrap());
        assert_eq!(through[0].models.len(), Model::ALL.len());
    }

    #[test]
    fn a_work_document_out_of_shape_is_refused() {
        let bytes = encode_work(&[row(1)]).unwrap();
        assert_eq!(decode_work(&bytes[..bytes.len() - 1]), Err(FeedError::Malformed));
        assert_eq!(decode_work(&bytes[..WORK_HEADER_LEN - 1]), Err(FeedError::Malformed));
        let with = |at: usize, value: u8| {
            let mut changed = bytes.clone();
            changed[at] = value;
            decode_work(&changed)
        };
        let mut extra = bytes.clone();
        extra.push(0);
        assert_eq!(decode_work(&extra), Err(FeedError::Malformed));
        assert_eq!(with(0, b'X'), Err(FeedError::Malformed));
        assert_eq!(with(7, b'2'), Err(FeedError::Malformed), "another layout's magic");
        assert_eq!(with(WORK_HEADER_LEN - 1, 2), Err(FeedError::Malformed), "a count of 2, 1 row");
        let last = bytes.len() - 1;
        // From the end of the row: expected cached (8), pays, speed, provider.
        assert_eq!(with(last - 8, 2), Err(FeedError::Flag));
        assert_eq!(with(last - 9, 9), Err(FeedError::UnknownCode));
        assert_eq!(with(last - 10, 250), Err(FeedError::UnknownCode));
        assert_eq!(with(WORK_HEADER_LEN + 34, 99), Err(FeedError::UnknownCode), "the model");
        // Cached above prompt: the second count's low byte.
        assert_eq!(with(WORK_HEADER_LEN + 39 + 15, 200), Err(FeedError::Tokens));
        let mut huge = WORK_MAGIC.to_vec();
        huge.extend_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(decode_work(&huge), Err(FeedError::TooMany));
    }

    #[test]
    fn more_rows_than_a_work_set_holds_are_refused() {
        let rows = vec![row(1); WORK_ROWS_MAX + 1];
        assert_eq!(encode_work(&rows), Err(FeedError::TooMany));
        assert_eq!(work_hash(&rows), Err(FeedError::TooMany));
        let mut over = WORK_MAGIC.to_vec();
        over.extend_from_slice(&(WORK_ROWS_MAX as u32 + 1).to_be_bytes());
        assert_eq!(decode_work(&over), Err(FeedError::TooMany), "refused before the rows are read");
    }
}
