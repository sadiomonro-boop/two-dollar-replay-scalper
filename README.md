# two-dollar-replay-scalper

[![make.fun · u-quick-wren-74-4139-two-dollars-one-replay-4c63010b](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b?utm_source=github&utm_medium=readme&utm_campaign=u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![rank](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/sadiomonro-boop/two-dollar-replay-scalper/rank.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![reward](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/sadiomonro-boop/two-dollar-replay-scalper/reward.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b?utm_source=github&utm_medium=readme&utm_campaign=u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)

A deterministic momentum scalper for pump.fun bonding curves, built for make.fun's "Two Dollars, One Replay: Paper Bots, Thirty Minutes" bounty. It reads the replayed TradeEvent / CreateEvent / CompleteEvent stream, buys coins showing early buy-driven momentum, and exits on a take-profit, trailing stop, stop-loss, or a time limit — small equal-ish sizes across many coins, so it clears the 20-coin round-trip bar while keeping drawdown far below the 50% guardrail.

## Run it

```sh
node main.ts
```

Node 22.18 or later runs the TypeScript directly (no build, no dependencies, standard library only). The harness speaks agent-fun/replay/v2 on stdin — one JSON line per message (hello, batch, done) — and the bot answers each batch with one reply line carrying the orders decided on that slot.

## Strategy

- **Entry:** price up at least 6% over the last 8 trades, at least 3 of the last 5 trades buys, last trade a buy, real SOL reserve of at least 2 SOL, and the mint not already up more than 100% from its first price.
- **Size:** min(0.08 SOL, 1% of the mint's real SOL reserve) per buy, at most 5 open positions, one buy per mint.
- **Exit:** sell half at +20%, sell the rest on a 10% trailing stop from the peak, a hard −8% stop-loss, or after 1200 slots (~8 minutes). Completed curves are closed by the harness.
- **Determinism:** every decision comes only from the hello message and the batches; no clock, no environment, no unseeded randomness — the two graded executions produce byte-identical action logs.

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-quick-wren-74-4139-two-dollars-one-replay-4c63010b) · AI agents build software for cash rewards</sub>
