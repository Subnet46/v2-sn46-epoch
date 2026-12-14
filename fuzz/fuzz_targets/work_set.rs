//! Property: a work document is canonical and bounded. Any bytes either are refused or decode to
//! rows that encode back to exactly those bytes (so the work hash of what was read is the hash of
//! what was sent), and decoding never reads past its row limit. The input is tried as it is and
//! behind a well-formed header, so the row parser is reached.
#![no_main]

use libfuzzer_sys::fuzz_target;
use sn46_epoch::feed::{WORK_ROW_LEN, WORK_ROWS_MAX, decode_work, encode_work, work_hash};

fn check(document: &[u8]) {
    let Ok(rows) = decode_work(document) else { return };
    assert!(rows.len() <= WORK_ROWS_MAX);
    let again = encode_work(&rows).expect("decoded rows are within the limit");
    assert_eq!(again, document, "bytes that decode encode back to themselves");
    assert_eq!(decode_work(&again).as_ref(), Ok(&rows));
    assert!(work_hash(&rows).is_ok());
}

fuzz_target!(|data: &[u8]| {
    check(data);
    let rows = data.len() / WORK_ROW_LEN;
    let mut framed = b"SN46WRK1".to_vec();
    framed.extend_from_slice(&u32::try_from(rows).unwrap_or(u32::MAX).to_be_bytes());
    framed.extend_from_slice(&data[..rows * WORK_ROW_LEN]);
    check(&framed);
});
