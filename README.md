# sn46-epoch

What an epoch close reads, shared by the validator's signer (which builds the epoch summary from
it) and its auditor (which rebuilds the summary from the same reads and checks the signer's).

- `close::gather`: everything one close needs (`CloseFacts`, `EpochConfig`), gathered the same way
  by signer and auditor; `CloseFacts::context` hands it to `sn46-payout`.
- `store::Store`: the ledger's settled work between two watermarks, the balances the previous
  settlement carried, the rate cards, and the validator tables (watermarks, summaries, audit
  verdicts, payouts). Each process connects with its own Postgres role.
- `inputs`: settled work folded into the payout core's `MinerInput`s (pure).
- `view`: the chain at the close block as the payout core needs it: metagraph, pool, consensus mode.
- `rates`: rate files (the TOML control loads) read back into `RateCard`s.
- `deploy::Deployment`: the deployment file every validator process reads (ledger and chain URLs,
  netuid, burn uid, the signer and auditor public keys, key files); its fields are documented in
  `src/deploy.rs`.
- An epoch's key in the validator tables is the claim epoch's last block.

## Build and test

```sh
cargo test
```

Unit tests only; the Postgres and chain paths are exercised by `sn46-validator`'s tests. Full house
checks: `scripts/check-rust-quality.py --root <this clone>` from the v2 workspace.

Used by `sn46-validator` (signer and auditor); builds on `v2-sn46-payout`, `v2-sn46-chain` and
`v2-sn46-ledger`. Decisions: ADR 0009 (payout schedule), 0018 (canonical summary and separate
auditor).
