# sn46-epoch

What an epoch close reads, shared by the signer and the auditor: settled work and balances from the ledger, rate cards, and the chain's metagraph and pool at the close block.

Split out of `sn46-validator` with its history (ADR 0023); the services pin it by git revision.

Checks: `../../scripts/check-rust-quality.py --root <this clone>` from the v2 workspace (fmt, house rules, clippy, tests, canary build, nested builds). House style: sn46-shared's `STYLE.md`.
