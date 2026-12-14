# sn46-epoch

What an epoch close reads, shared by the validator's signer (which builds the epoch summary from
it) and its auditor (which rebuilds the summary from the same reads and checks the signer's).

- `close::gather`: everything one close needs (`CloseFacts`, `EpochConfig`), gathered the same way
  by signer and auditor; `CloseFacts::context` hands it to `sn46-payout`.
- `source::EpochSource`: the ledger as one validator sees it: where a close starts (its own last
  summary or the reference validator's checkpoint), the work between two watermarks, the rate cards
  that work cites, and the validator's own summaries, audit verdicts, payout lines and mode A
  commits; writes are insert-once and answer with what is stored. `store::Store` is it over
  Postgres on the per-validator schema, with the role of control's ledger endpoint (`sn46_feed`,
  ADR 0026); `mem::MemLedger` in memory for tests; `tests/sources.rs` holds both to one contract.
- `boundary`: what control's boundary job writes: an epoch's watermark and its work set, under
  the ledger's epoch lock; every missed boundary, oldest first, on a return after an outage; a
  work set for a watermark recorded before work sets were.
- `inputs`: settled work folded into the payout core's `MinerInput`s (pure).
- `view`: the chain at the close block as the payout core needs it: metagraph, pool, consensus mode.
- `rates`: the one parser of rate files (the TOML control loads and the ledger keeps):
  `parse_rate_file(body, Reading::Load | Reading::Stored)` gives the card and control's cost
  figures beside it.
- `feed`: the work set of an epoch in its one bounded encoding (`encode_work`, `decode_work`) and
  its SHA-256, the work hash a summary carries.
- `deploy::Deployment`: the deployment file every validator process reads (ledger and chain URLs,
  netuid, burn uid, the signer and auditor public keys, key files); its fields are documented in
  `src/deploy.rs`.
- An epoch's key in the validator tables is the claim epoch's last block.

## Build and test

```sh
SN46_LEDGER_TEST_URL=$(../sn46-router/scripts/test-pg.sh start) cargo test
```

The database tests (`tests/`) each make and drop their own database on that throwaway local
Postgres; without the variable they print SKIPPED and pass. Full house
checks: `scripts/check-rust-quality.py --root <this clone>` from the v2 workspace.

Used by `sn46-validator` (signer and auditor); builds on `v2-sn46-payout`, `v2-sn46-chain` and
`v2-sn46-ledger`. Decisions: ADR 0009 (payout schedule), 0018 (canonical summary and separate
auditor).
