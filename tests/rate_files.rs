//! Every rate file found in the repos and the campaigns (copied to `tests/fixtures/rates`, named
//! `<campaign>__<path>`), read under both readings: a file that loads reads back from the ledger
//! as the same card with the same figures, and a file that does not load says why.
#![allow(clippy::unwrap_used, clippy::disallowed_macros, clippy::panic)]

use sn46_epoch::rates::{RATE_FILE_BYTES_MAX, RateFileError, Reading, parse_rate_file};
use sn46_types::ids::Model;
use sn46_types::units::Payout;

fn fixtures() -> Vec<(String, Vec<u8>)> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/rates");
    let mut files: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read(path).unwrap())
        })
        .collect();
    files.sort();
    files
}

#[test]
fn every_rate_file_parses_under_both_readings_to_the_same_card() {
    let files = fixtures();
    assert_eq!(files.len(), 23, "the fixtures are all here");
    let (mut loaded, mut fake) = (0, 0);
    let mut models = std::collections::BTreeSet::<Model>::new();
    let mut forms = [0u32; 3];
    for (name, body) in &files {
        assert!(body.len() <= RATE_FILE_BYTES_MAX, "{name}");
        let stored =
            parse_rate_file(body, Reading::Stored).unwrap_or_else(|e| panic!("{name}: {e}"));
        models.insert(stored.card().model());
        match stored.card().payout() {
            Payout::Posted(_) => forms[0] += 1,
            Payout::CostPlus(_) => forms[1] += 1,
            Payout::Reference { .. } => forms[2] += 1,
        }
        match parse_rate_file(body, Reading::Load) {
            Ok(file) => {
                assert_eq!(file, stored, "{name}: one card, one set of figures");
                loaded += 1;
            }
            // A load-test card costs the dev build's fake provider, which a release build does
            // not know: control's release build refuses to load it, and a release validator
            // reads it back without that row.
            Err(RateFileError::UnknownProvider(provider)) => {
                assert_eq!(provider, "fake", "{name}");
                assert!(name.ends_with("-fake.toml") || name.contains("rates-launch"), "{name}");
                assert!(!stored.provider_costs().is_empty(), "{name}: real rows are kept");
                fake += 1;
            }
            Err(e) => panic!("{name}: {e}"),
        }
    }
    assert_eq!(loaded + fake, files.len());
    assert!(loaded >= 10 && fake >= 5, "{loaded} loaded, {fake} with the fake");
    assert_eq!(models.len(), Model::ALL.len(), "a card of every model");
    assert!(forms.iter().all(|n| *n > 0), "posted, cost-plus and reference cards: {forms:?}");
}
