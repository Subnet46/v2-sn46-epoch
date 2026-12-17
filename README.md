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
- `boundary`: what control's boundary job writes: an epoch's watermark at the journal's top (the
  ledger's epoch lock is held for reading that top, no longer) and then its work set, built with
  no lock held; every missed boundary, oldest first, on a return after an outage; no watermark
  beyond what the reference validator's next close can read (one work set's rows, at most 1,024
  non-empty sets, above its latest stored summary), so a backlog drains one set per close; a work
  set for a watermark that waits for one. No summary is stored for an epoch whose work set is
  not recorded yet.
- `inputs`: settled work folded into the payout core's `MinerInput`s (pure).
- `view`: the chain at the close block as the payout core needs it: metagraph, pool, consensus mode.
- `rates`: the one parser of rate files (the TOML control loads and the ledger keeps):
  `parse_rate_file(body, Reading::Load | Reading::Stored)` gives the card and control's cost
  figures beside it.
- `feed`: the work set of an epoch in its one bounded encoding (`encode_work`, `decode_work`) and
  its SHA-256, the work hash a summary carries. `feed::wire`: the ledger endpoint's messages, a
  `Request` and an `Answer` per source method (binary, versioned, bounded, canonical), their
  routes, and the bytes a request is signed over; control's handlers and the validator's adapter
  both use them.
- `deploy::Deployment`: the deployment file every validator process reads (ledger and chain URLs,
  netuid, burn uid, the signer and auditor public keys, key files); its fields are documented in
  `src/deploy.rs`.
- An epoch's key in the validator tables is the claim epoch's last block.

## Build and test

```sh
cargo test                                                                   # no database
SN46_LEDGER_TEST_URL=$(../sn46-router/scripts/test-pg.sh start) cargo test --features postgres
```

The Postgres side (`store`, `boundary`, and with them diesel and `sn46-ledger`) is the cargo
feature `postgres`, off by default: control enables it; a validator reaches the ledger through
control's endpoint and links no database client. The default `cargo test` runs everything else,
the source contract against the memory ledger included. With the feature, the database tests
(`tests/`) each make and drop their own database on that throwaway local Postgres; without the
variable they print SKIPPED and pass. Full house checks: `scripts/check-rust-quality.py --root
<this clone>` from the v2 workspace (it builds the default features only).

Used by `sn46-validator` (signer and auditor); builds on `v2-sn46-payout`, `v2-sn46-chain` and
`v2-sn46-ledger`. Decisions: ADR 0009 (payout schedule), 0018 (canonical summary and separate
auditor).
