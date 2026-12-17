//! Property: the ledger endpoint's messages are canonical and bounded. Any bytes either are
//! refused or decode to a request or an answer that encodes back to exactly those bytes, so the
//! body hash a request was signed over is the hash of what was read. The input is tried as it
//! is and behind the magic, so every kind's parser is reached.
#![no_main]

use libfuzzer_sys::fuzz_target;
use sn46_epoch::feed::wire::{Answer, Request, ROUTES};

fn check(message: &[u8]) {
    if let Ok(request) = Request::decode(message) {
        let again = request.encode().expect("what decodes is within every bound");
        assert_eq!(again, message, "bytes that decode encode back to themselves");
        assert!(ROUTES.contains(&request.route()));
        assert!(Answer::decode(message).is_err(), "a request is not an answer");
    }
    if let Ok(answer) = Answer::decode(message) {
        let again = answer.encode().expect("what decodes is within every bound");
        assert_eq!(again, message, "bytes that decode encode back to themselves");
    }
}

fuzz_target!(|data: &[u8]| {
    check(data);
    let mut framed = b"SN46LED1".to_vec();
    framed.extend_from_slice(data);
    check(&framed);
});
