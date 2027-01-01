# lichtung

![Rust · Actors](https://img.shields.io/badge/Rust-Actors-26675f?style=flat-square)

Every message in a Lichtung mailbox has a vector clock. Record a run on several cores, then replay a compatible order of events on the deterministic executor. Both executors run the same actor code.

[Crates](#crates) · [Usage](#usage) · [Performance](#performance)

<img src="docs/readme/concurrent-quotes.png" width="610" alt="One tick causes a fast quote and a slow quote. Neither quote depends on the other. Either can reach the book first.">

In the [risk desk example](#risk-desk-example-on-real-market-data), both pricers see the same tick. The book can receive the two quotes in either order without violating causality. [Figure source](docs/readme/concurrent-quotes.tex)

## Crates

- `lichtung-clock`: vector clocks and Lamport stamps with exact happens-before embedding.
- `lichtung-log`: causal event log format (JSON-lines), schema-compatible with the `concurrency-causality` analyser.
- `lichtung-core`: `Actor`, `Addr`, and `Context` traits; the object-safe `Dispatch` seam.
- `lichtung-prod`: Tokio executor with batched causal-log recording.
- `lichtung-replay`: poset build, Kahn linearisation, and deterministic re-execution with byte-exact causal-structure fidelity checking. Payload equality is not established by the current event schema.

## Usage

Add the crates you need to your `Cargo.toml`. The minimal production setup:

```toml
lichtung-clock = "0.1"
lichtung-log = "0.1"
lichtung-core = "0.1"
lichtung-prod = "0.1"
```

Add `lichtung-replay` for offline replay and fidelity checking. For complete logs, `Poset::validate_complete_embedding` verifies the exact vector-clock recurrence, unique coordinates and message endpoints. The basic `validate` method checks reconstructed edges and also accommodates partial logs.

## Risk desk example on real market data

`crates/lichtung-replay/examples/risk_desk.rs` runs an end-to-end example from the source repository on
real Binance BTC/ETH/SOL 1-minute klines (committed as fixtures). Ten actors:
world feeds into fast (Black-Scholes) and slow (CRR binomial tree) pricers per
symbol, which fan into a book aggregator (EWMA + last-write-wins) and a
portfolio risk actor (realised variation).

The bug: each tick's fast and slow quotes are causally concurrent (spacelike),
so the book's fold order and the portfolio risk number are scheduler-determined.
This is invisible to any timestamp or value log and is legible only from the
vector-clock record. The readback proves it: 100% of fast-vs-slow quote pairs
into the book are incomparable by vector clock. The replay tests check byte-identical replay for the recorded fixture.

```
cargo run -p lichtung-replay --example risk_desk
```

Tunable via `LICHTUNG_TICKS` and `LICHTUNG_TREE`.

## Performance

The actor hot path is allocation-light: `ActorId` is `Arc<str>` (clones are
refcount bumps), each message allocates one payload box plus one vclock snapshot,
per-actor clocks are owned with no shared locks, cross-task state is atomic, and
the causal log is written by a single dedicated task that batches with a
`BufWriter` and flushes only when its queue drains.

```
cargo bench -p lichtung-prod
```

reports messages per second through a 4-stage relay.

## License

MIT OR Apache-2.0
