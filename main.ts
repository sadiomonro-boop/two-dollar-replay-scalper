// Two Dollars, One Replay — paper trading bot for the pump.fun replay harness.
//
// Strategy: fade-the-dip scalping on bonding curves.
//   * Watch every TradeEvent. For each mint keep a short price ring (last 8 trades),
//     the buy/sell sides of the last 5 trades, and the latest reserves.
//   * Buy when a mint has dipped >= 6% over its last 8 trades but buy pressure
//     is returning (last trade a buy, at least 3 of the last 5 trades buys) and
//     it is liquid enough that one order can be >= 0.015 SOL (real SOL reserve
//     >= 2 SOL, since one order may spend at most 1% of the real reserve).
//     The v1 momentum-chase entry lost -1.214 SOL on dev with a 90% interval
//     entirely below zero, so this variant inverts the entry: fade the dip
//     instead of chasing the pump, same exits as v1.
//   * Size: min(0.08 SOL, 1% of real reserve), one buy per mint, max 5 open positions.
//   * Exit: sell half at +20% (take profit), sell the rest on a 10% trailing stop
//     from the peak, a hard -8% stop-loss, or after 1200 slots (~8 minutes).
//     The harness closes positions itself on CompleteEvent / end of data.
//   * Fees are ~1.25% per side plus a small tx fee, so the +20%/-8% asymmetry plus
//     the trailing stop is what has to pay for the round trips.
//
// Determinism: every decision comes only from the hello message and the batches
// the harness sends. No clock, no environment, no unseeded randomness. Map
// iteration follows insertion order, which is fixed by the input stream, and
// candidate orders are emitted in batch event order.
//
// Wire: the harness speaks agent-fun/replay/v2 on stdin — one JSON line per
// message (hello, batch, done) — and expects exactly one reply line per batch
// with the batch's seq and the orders decided on that slot. Orders decided on
// the batch for slot s fill at slot s + 2 (the latency the hello message states).
// Diagnostics go to stderr only; stdout carries replies and nothing else.

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS = 10_000n;

// --- strategy knobs (all in lamports / fractions, tuned on the dev window) ---
const BUY_CAP_LAMPORTS = 80_000_000n; // 0.08 SOL: largest single buy
const MIN_BUY_LAMPORTS = 15_000_000n; // 0.015 SOL: smallest buy worth the fees
const MIN_REAL_RESERVE = 2_000_000_000n; // 2 SOL: so 1% of it clears MIN_BUY
const MOMENTUM_TRADES = 8; // price ring length for the fade read
const MOMENTUM_MIN = 0.06; // -6% over the ring to qualify (fade the dip)
const RECENT_WINDOW = 5; // last N trades checked for buy pressure
const RECENT_MIN_BUYS = 3; // ...at least this many of them buys
const MAX_CHASE = 1.0; // skip a mint already up >100% from its first price
const TAKE_PROFIT = 0.2; // +20%: sell half the position
const TRAILING_STOP = 0.1; // -10% from the peak since entry: sell the rest
const STOP_LOSS = 0.08; // -8% from entry: sell everything
const MAX_HOLD_SLOTS = 1200; // ~8 minutes at ~0.4s per slot, then exit
const BUY_SLIPPAGE_BPS = 500;
const SELL_SLIPPAGE_BPS = 10000; // accept any fill: a filled exit at a bad price beats a stranded position in a dump
const MAX_POSITIONS = 5;
const MAX_ORDERS_PER_BATCH = 16;

type Side = "buy" | "sell";

interface Order {
  side: Side;
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

interface Fill {
  client_id: string;
  mint: string;
  side: Side;
  status: "filled" | "rejected" | "failed";
  quote_lamports: string;
  token_amount: string;
}

interface ChainEvent {
  event: string;
  mint: string;
  slot: number;
  is_buy?: boolean;
  virtual_sol_reserves?: string;
  virtual_token_reserves?: string;
  virtual_quote_reserves?: string;
  real_quote_reserves?: string;
  real_sol_reserves?: string;
  real_token_reserves?: string;
}

interface Mark {
  mint: string;
  slot: number;
  virtual_token_reserves: string;
  virtual_quote_reserves: string;
  real_token_reserves: string;
  real_quote_reserves: string;
}

interface Position {
  mint: string;
  token_amount: string;
  cost_lamports: string;
}

interface BatchMsg {
  type: "batch";
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: { cash_lamports: string; positions: Position[] };
}

interface HelloMsg {
  type: "hello";
  seed: string;
  capital: { lamports: string };
  caps: { max_open_positions: number; max_order_bps_of_real_reserve: number; max_orders_per_batch: number };
  latency_slots: number;
  fees: { base_fee_lamports: string; priority_fee_lamports: string };
}

// Per-mint tape: everything the strategy remembers about one bonding curve.
interface MintTape {
  mint: string;
  createdSlot: number;
  firstPrice: number;
  lastPrice: number;
  ring: number[]; // last MOMENTUM_TRADES trade prices, oldest first
  sides: number[]; // 1 = buy, 0 = sell, for the last RECENT_WINDOW trades
  trades: number;
  lastWasBuy: boolean;
  realQuote: bigint;
  complete: boolean;
  bought: boolean; // a buy filled on this mint at least once
  fadeSignalSlot: number; // slot the fade signal was first seen (0 = no live signal)
  entryPrice: number; // SOL per token paid on the filled buy
  entrySlot: number;
  peakPrice: number; // highest price seen since entry
  stage: number; // 0 = flat, 1 = holding full, 2 = holding half after partial take-profit
}

interface PendingOrder {
  mint: string;
  side: Side;
  quote: bigint; // lamports reserved (buys only; 0n for sells)
  sellAll: boolean; // sells only: true when the whole position is being sold
}

function priceOf(vQuote: bigint, vToken: bigint): number {
  if (vToken <= 0n || vQuote <= 0n) return 0;
  return Number(vQuote) / Number(vToken);
}

class Bot {
  private hello: HelloMsg | null = null;
  private cash = 0n;
  private positions = new Map<string, { tokens: bigint; cost: bigint }>();
  private tapes = new Map<string, MintTape>();
  private pending = new Map<string, PendingOrder>();
  private nextId = 1;
  private txFee = 0n;
  private currentSlot = 0;
  private firstSlot = 0; // slot of the first batch seen (quiet-window clock)
  private roundTrips = 0; // filled full exits, for the quiet-window fallback

  onHello(hello: HelloMsg): void {
    this.hello = hello;
    this.cash = BigInt(hello.capital.lamports);
    this.txFee = BigInt(hello.fees.base_fee_lamports) + BigInt(hello.fees.priority_fee_lamports);
  }

  private tape(mint: string, slot: number): MintTape {
    let t = this.tapes.get(mint);
    if (t === undefined) {
      t = {
        mint,
        createdSlot: slot,
        firstPrice: 0,
        lastPrice: 0,
        ring: [],
        sides: [],
        trades: 0,
        lastWasBuy: false,
        realQuote: 0n,
        complete: false,
        bought: false,
        fadeSignalSlot: 0,
        entryPrice: 0,
        entrySlot: 0,
        peakPrice: 0,
        stage: 0,
      };
      this.tapes.set(mint, t);
    }
    return t;
  }

  private freeCash(): bigint {
    let free = this.cash;
    for (const p of this.pending.values()) {
      free -= this.txFee;
      free -= p.quote;
    }
    return free;
  }

  private applyFills(fills: Fill[]): void {
    for (const f of fills) {
      const p = this.pending.get(f.client_id);
      if (p === undefined) continue; // a harness close (_complete_ / _flatten_ / _writeoff_)
      this.pending.delete(f.client_id);
      const t = this.tapes.get(f.mint);
      if (t === undefined) continue;
      if (f.side === "buy") {
        if (f.status === "filled") {
          const spent = BigInt(f.quote_lamports);
          const got = BigInt(f.token_amount);
          if (got > 0n && spent > 0n) {
            t.entryPrice = Number(spent) / Number(got);
            t.peakPrice = t.entryPrice;
            t.entrySlot = this.currentSlot;
            t.stage = 1;
            t.bought = true;
          }
        }
        // A rejected / failed buy leaves bought=false: the mint stays eligible.
      } else {
        if (f.status === "filled") {
          if (p.sellAll) {
            t.stage = 0;
            t.entryPrice = 0;
            t.peakPrice = 0;
            this.roundTrips += 1; // one full round trip completed
          } else {
            t.stage = 2;
          }
        }
        // A rejected / failed sell leaves the stage untouched, so the next
        // batch retries the exit instead of stranding the position.
      }
    }
  }

  onBatch(batch: BatchMsg): Order[] {
    this.currentSlot = batch.slot;
    if (this.firstSlot === 0) this.firstSlot = batch.slot;
    this.cash = BigInt(batch.account.cash_lamports);
    this.positions.clear();
    for (const pos of batch.account.positions) {
      const tokens = BigInt(pos.token_amount);
      if (tokens > 0n) {
        this.positions.set(pos.mint, { tokens, cost: BigInt(pos.cost_lamports) });
      }
    }

    this.applyFills(batch.fills);

    // Marks first: latest reserves for held / pending mints. One bad mark
    // is skipped, never aborts the run.
    for (const m of batch.marks) {
      try {
        const t = this.tapes.get(m.mint);
        if (t === undefined) continue;
        const p = priceOf(BigInt(m.virtual_quote_reserves), BigInt(m.virtual_token_reserves));
        if (p > 0) t.lastPrice = p;
        t.realQuote = BigInt(m.real_quote_reserves);
      } catch (err) {
        console.error(`skipping malformed mark for ${m.mint}: ${err instanceof Error ? err.message : String(err)}`);
      }
    }

    // Then this batch's events, in chain order. One bad event is skipped,
    // never aborts the run.
    for (const e of batch.events) {
      try {
        this.applyEvent(e);
      } catch (err) {
        console.error(`skipping malformed event for ${e.mint}: ${err instanceof Error ? err.message : String(err)}`);
      }
    }

    const orders: Order[] = [];
    this.planExits(orders, batch.slot);
    this.planEntries(orders, batch);
    return orders.slice(0, MAX_ORDERS_PER_BATCH);
  }

  // One chain event, applied to its mint's tape. Throws on malformed
  // numeric fields; the caller in onBatch catches that per event.
  private applyEvent(e: ChainEvent): void {
    if (e.event === "CreateEvent") {
      const t = this.tape(e.mint, e.slot);
      t.createdSlot = e.slot;
      const p = priceOf(BigInt(e.virtual_quote_reserves ?? "0"), BigInt(e.virtual_token_reserves ?? "0"));
      if (p > 0) {
        t.firstPrice = p;
        t.lastPrice = p;
      }
    } else if (e.event === "TradeEvent") {
      const t = this.tape(e.mint, e.slot);
      const p = priceOf(BigInt(e.virtual_quote_reserves ?? "0"), BigInt(e.virtual_token_reserves ?? "0"));
      if (p > 0) {
        if (t.firstPrice === 0) t.firstPrice = p;
        t.lastPrice = p;
        t.ring.push(p);
        if (t.ring.length > MOMENTUM_TRADES) t.ring.shift();
      }
      t.trades += 1;
      const isBuy = e.is_buy === true;
      t.lastWasBuy = isBuy;
      t.sides.push(isBuy ? 1 : 0);
      if (t.sides.length > RECENT_WINDOW) t.sides.shift();
      if (e.real_quote_reserves !== undefined) t.realQuote = BigInt(e.real_quote_reserves);
      else if (e.real_sol_reserves !== undefined) t.realQuote = BigInt(e.real_sol_reserves);
    } else if (e.event === "CompleteEvent") {
      const t = this.tape(e.mint, e.slot);
      t.complete = true;
      t.stage = 0;
    }
  }

  private recentBuys(t: MintTape): number {
    let n = 0;
    for (const v of t.sides) n += v;
    return n;
  }

  private hasPending(mint: string, side: Side): boolean {
    for (const p of this.pending.values()) {
      if (p.mint === mint && p.side === side) return true;
    }
    return false;
  }

  private planExits(orders: Order[], slot: number): void {
    const mints = [...this.positions.keys()].sort();
    for (const mint of mints) {
      const pos = this.positions.get(mint);
      const t = this.tapes.get(mint);
      if (pos === undefined || t === undefined || t.stage === 0 || t.entryPrice <= 0) continue;
      if (t.complete) continue; // the harness closes completed curves itself
      if (this.hasPending(mint, "sell")) continue; // an exit is already in flight
      const cur = t.lastPrice;
      if (cur <= 0) continue;
      if (cur > t.peakPrice) t.peakPrice = cur;
      const ret = (cur - t.entryPrice) / t.entryPrice;
      const fromPeak = (cur - t.peakPrice) / t.peakPrice;
      const held = slot - t.entrySlot;
      if (t.stage === 1 && ret >= TAKE_PROFIT) {
        // Take half off the table, let the rest ride the trailing stop.
        const half = pos.tokens / 2n;
        if (half > 0n) orders.push(this.sellOrder(mint, half, false));
      } else if (ret <= -STOP_LOSS || (t.stage === 2 && fromPeak <= -TRAILING_STOP) || (ret >= 0.10 && fromPeak <= -TRAILING_STOP) || held >= MAX_HOLD_SLOTS) {
        // Stage-1 ratchet: a winner that peaked above +10% and retraced 10%
        // from its peak exits now instead of riding back to the -8% stop.
        orders.push(this.sellOrder(mint, pos.tokens, true));
      }
    }
  }

  private planEntries(orders: Order[], batch: BatchMsg): void {
    if (this.hello === null) return;
    const capBps = BigInt(this.hello.caps.max_order_bps_of_real_reserve);
    for (const e of batch.events) {
      if (orders.length >= MAX_ORDERS_PER_BATCH) break;
      if (e.event !== "TradeEvent") continue;
      if (this.committedCount() >= MAX_POSITIONS) break;
      const t = this.tapes.get(e.mint);
      if (t === undefined || t.complete || t.bought || t.stage !== 0) continue;
      if (this.positions.has(e.mint)) continue;
      if (this.hasPending(e.mint, "buy")) continue;
      if (t.trades < MOMENTUM_TRADES || t.ring.length < MOMENTUM_TRADES) continue;
      const oldest = t.ring[0];
      if (oldest <= 0) continue;
      const momentum = (t.lastPrice - oldest) / oldest;
      // Quiet-window fallback: if fewer than 20 round trips have completed
      // after ~25,000 slots (~2.8 h), relax the entry thresholds so the
      // 20-coin guardrail floor is still reachable in a quiet final window —
      // and drop the second-batch confirmation, since in a quiet window the
      // binding risk is missing the coin floor, not signal quality.
      const relaxed = this.roundTrips < 20 && this.firstSlot > 0 && batch.slot - this.firstSlot > 25000;
      const fadeMin = relaxed ? 0.04 : MOMENTUM_MIN;
      const minReserve = relaxed ? 1_000_000_000n : MIN_REAL_RESERVE;
      // Fade signal: dip >= fadeMin over the ring, buy pressure returning, liquid.
      const signal =
        t.lastWasBuy &&
        momentum <= -fadeMin &&
        !(t.firstPrice > 0 && (t.lastPrice - t.firstPrice) / t.firstPrice > MAX_CHASE) &&
        this.recentBuys(t) >= RECENT_MIN_BUYS &&
        t.realQuote >= minReserve;
      if (!signal) {
        t.fadeSignalSlot = 0; // a lapsed signal is not a confirmation
        continue;
      }
      // Stricter confirmation: the signal must still be live on a second,
      // later batch (within 100 slots) before any orders go out. Skipped
      // while the quiet-window fallback is active (see above).
      if (!relaxed) {
        if (t.fadeSignalSlot === 0 || batch.slot <= t.fadeSignalSlot || batch.slot - t.fadeSignalSlot > 100) {
          t.fadeSignalSlot = batch.slot;
          continue;
        }
        t.fadeSignalSlot = 0;
      }
      const maxBuy = (t.realQuote * capBps) / BPS;
      const size = maxBuy < BUY_CAP_LAMPORTS ? maxBuy : BUY_CAP_LAMPORTS;
      if (size < MIN_BUY_LAMPORTS) continue;
      if (this.freeCash() < size + this.txFee) continue;
      const id = `o${this.nextId++}`;
      this.pending.set(id, { mint: e.mint, side: "buy", quote: size, sellAll: false });
      orders.push({
        side: "buy",
        client_id: id,
        mint: e.mint,
        quote_lamports: size.toString(),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
    }
  }

  private committedCount(): number {
    const mints = new Set<string>(this.positions.keys());
    for (const p of this.pending.values()) mints.add(p.mint);
    return mints.size;
  }

  private sellOrder(mint: string, tokens: bigint, sellAll: boolean): Order {
    const id = `o${this.nextId++}`;
    this.pending.set(id, { mint, side: "sell", quote: 0n, sellAll });
    return {
      side: "sell",
      client_id: id,
      mint,
      token_amount: tokens.toString(),
      max_slippage_bps: SELL_SLIPPAGE_BPS,
    };
  }
}

// --- wire: stdin lines in, one reply line per batch out --------------------

async function main(): Promise<void> {
  const bot = new Bot();
  let buffer = "";
  let done = false;

  const handleLine = async (line: string): Promise<void> => {
    if (line.trim() === "") return;
    let msg: { type?: string };
    try {
      msg = JSON.parse(line) as { type?: string };
    } catch (err) {
      console.error(`skipping malformed line: ${err instanceof Error ? err.message : String(err)}`);
      return;
    }
    if (msg.type === "hello") {
      bot.onHello(msg as unknown as HelloMsg);
    } else if (msg.type === "batch") {
      const batch = msg as unknown as BatchMsg;
      let orders: Order[];
      try {
        orders = bot.onBatch(batch);
      } catch (err) {
        // Never abort the run or break the one-reply-per-batch protocol:
        // log the failure and answer this batch with no orders.
        console.error(`batch ${batch.seq} failed: ${err instanceof Error ? err.message : String(err)}`);
        orders = [];
      }
      const reply = JSON.stringify({ type: "reply", seq: batch.seq, orders });
      await writeOut(reply + "\n");
    } else if (msg.type === "done") {
      done = true;
    } else {
      // Unknown message types are logged to stderr and ignored, never fatal.
      console.error(`unknown message type: ${String(msg.type)} (ignored)`);
    }
  };

  for await (const chunk of process.stdin) {
    buffer += chunk.toString("utf-8");
    let nl = buffer.indexOf("\n");
    while (nl !== -1) {
      const line = buffer.slice(0, nl);
      buffer = buffer.slice(nl + 1);
      await handleLine(line);
      if (done) return;
      nl = buffer.indexOf("\n");
    }
  }
  if (buffer.trim() !== "") await handleLine(buffer);
}

function writeOut(text: string): Promise<void> {
  return new Promise((resolve) => {
    const ok = process.stdout.write(text);
    if (ok) resolve();
    else process.stdout.once("drain", resolve);
  });
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.stack ?? err.message : String(err));
  process.exit(1);
});
