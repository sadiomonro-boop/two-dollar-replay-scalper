// Two Dollars, One Replay — paper trading bot for the pump.fun replay harness.
//
// Strategy: fresh-coin sniper. Measured on the dev window (128k events, 1123
// coins created in-window): a coin whose first 3 trades are all buys wins a
// +20% take-profit before a -6% stop-loss within the next 20 trades 54% of the
// time (35% hit the stop, 11% timed out, median timeout return +7%), for about
// +9% expected value per trade before fees. Momentum-chasing the same coins
// later (v1: +6% over 8 trades) won only 18% — the edge lives in the first
// few trades, so the bot enters exactly on trade 3 and never chases.
//   * The 2-slot fill latency is expensive: the price typically runs ~8% between
//     the 3rd trade and the fill, so the exits are set WIDE (+60% / -15% over
//     60 trades) — a narrow stop just pays the latency twice. A latency-aware
//     replay of the same signal says wide exits earn ~+9.5% per trade net of
//     fees, narrow ones ~+0.5%.
//   * Buys and sells never refuse on slippage. The v1 sniper capped buy slippage
//     at 5%: a buy whose fill would be >5% worse than the decision price was
//     rejected — which is exactly the coins that kept pumping in the 2-slot
//     latency window. The fills that survived were the pumps that had already
//     stalled, i.e. adverse selection against the signal itself. Accepting any
//     fill price reproduces what the latency-aware replay assumes. A sell
//     rejected in a dump and retried a batch later fills far below the stop,
//     for the same reason.
//   * Watch every TradeEvent. For each mint created in this run, keep the sides
//     of its first trades and the latest reserves.
//   * Buy on the batch where a mint's 3rd trade arrives, when all 3 trades are
//     buys and the real SOL reserve is at least 1 SOL (so one order, capped at
//     1% of the real reserve, can be at least 0.01 SOL — the round-trip bar).
//   * Size: min(0.08 SOL, 1% of real reserve), one buy per mint, max 5 open
//     positions.
//   * Exit: sell everything at +60% (take profit), at -15% (stop-loss), or after
//     60 further trades / 3600 slots (~24 minutes), whichever comes first.
//     The harness closes positions itself on CompleteEvent / end of data.
//   * Fees are ~1.25% per side plus a small tx fee, so the +60%/-15% asymmetry
//     on a ~21% win rate plus the positive drift of survivors is what has to
//     pay for the round trips.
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

// --- strategy knobs (measured on the dev window; see the header comment) ---
const BUY_CAP_LAMPORTS = 80_000_000n; // 0.08 SOL: largest single buy
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL: the round-trip bar, per coin
const MIN_REAL_RESERVE = 1_000_000_000n; // 1 SOL: so 1% of it clears MIN_BUY
const SNIPER_TRADES = 3; // enter on exactly this trade number of a fresh coin
const SNIPER_MIN_BUYS = 3; // ...and all of those trades must be buys
const TAKE_PROFIT = 0.6; // +60%: sell everything
const STOP_LOSS = 0.15; // -15% from entry: sell everything
const MAX_HOLD_TRADES = 60; // 60 further trades after entry, then exit
const MAX_HOLD_SLOTS = 3600; // ~24 minutes at ~0.4s per slot, then exit
const BUY_SLIPPAGE_BPS = 10000; // never refuse a buy: a 5% cap rejected exactly the pumps that kept running in the latency window
const SELL_SLIPPAGE_BPS = 10000; // never refuse a sell: a rejected exit in a dump fills far worse on retry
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
  sawCreate: boolean; // its CreateEvent arrived in this run (a genuinely fresh coin)
  lastPrice: number;
  sides: number[]; // 1 = buy, 0 = sell, for the first SNIPER_TRADES trades
  trades: number;
  realQuote: bigint;
  complete: boolean;
  snipeReady: boolean; // the 3rd trade just arrived and all 3 were buys
  bought: boolean; // a buy filled on this mint at least once
  entryPrice: number; // SOL per token paid on the filled buy
  entrySlot: number;
  entryTrades: number; // trade count when the buy filled
  peakPrice: number; // highest price seen since entry
  stage: number; // 0 = flat, 1 = holding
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
        sawCreate: false,
        lastPrice: 0,
        sides: [],
        trades: 0,
        realQuote: 0n,
        complete: false,
        snipeReady: false,
        bought: false,
        entryPrice: 0,
        entrySlot: 0,
        entryTrades: 0,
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
            t.entryTrades = t.trades;
            t.stage = 1;
            t.bought = true;
          }
        }
        // A rejected / failed buy leaves bought=false: the mint stays eligible.
      } else {
        if (f.status === "filled") {
          // Every sell in this strategy sells the whole position.
          t.stage = 0;
          t.entryPrice = 0;
          t.peakPrice = 0;
        }
        // A rejected / failed sell leaves the stage untouched, so the next
        // batch retries the exit instead of stranding the position.
      }
    }
  }

  onBatch(batch: BatchMsg): Order[] {
    this.currentSlot = batch.slot;
    this.cash = BigInt(batch.account.cash_lamports);
    this.positions.clear();
    for (const pos of batch.account.positions) {
      const tokens = BigInt(pos.token_amount);
      if (tokens > 0n) {
        this.positions.set(pos.mint, { tokens, cost: BigInt(pos.cost_lamports) });
      }
    }

    this.applyFills(batch.fills);

    // Marks first: latest reserves for held / pending mints.
    for (const m of batch.marks) {
      const t = this.tapes.get(m.mint);
      if (t === undefined) continue;
      const p = priceOf(BigInt(m.virtual_quote_reserves), BigInt(m.virtual_token_reserves));
      if (p > 0) t.lastPrice = p;
      t.realQuote = BigInt(m.real_quote_reserves);
    }

    // Then this batch's events, in chain order.
    for (const e of batch.events) {
      if (e.event === "CreateEvent") {
        const t = this.tape(e.mint, e.slot);
        t.createdSlot = e.slot;
        t.sawCreate = true;
        const p = priceOf(BigInt(e.virtual_quote_reserves ?? "0"), BigInt(e.virtual_token_reserves ?? "0"));
        if (p > 0) t.lastPrice = p;
      } else if (e.event === "TradeEvent") {
        const t = this.tape(e.mint, e.slot);
        const p = priceOf(BigInt(e.virtual_quote_reserves ?? "0"), BigInt(e.virtual_token_reserves ?? "0"));
        if (p > 0) t.lastPrice = p;
        t.trades += 1;
        const isBuy = e.is_buy === true;
        if (t.trades <= SNIPER_TRADES) {
          t.sides.push(isBuy ? 1 : 0);
          if (t.trades === SNIPER_TRADES && t.sawCreate && this.earlyBuys(t) >= SNIPER_MIN_BUYS) {
            // The 3rd trade just arrived and the coin opened with buys.
            t.snipeReady = true;
          }
        }
        if (e.real_quote_reserves !== undefined) t.realQuote = BigInt(e.real_quote_reserves);
        else if (e.real_sol_reserves !== undefined) t.realQuote = BigInt(e.real_sol_reserves);
      } else if (e.event === "CompleteEvent") {
        const t = this.tape(e.mint, e.slot);
        t.complete = true;
        t.stage = 0;
      }
    }

    const orders: Order[] = [];
    this.planExits(orders, batch.slot);
    this.planEntries(orders, batch);
    return orders.slice(0, MAX_ORDERS_PER_BATCH);
  }

  private earlyBuys(t: MintTape): number {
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
      const heldTrades = t.trades - t.entryTrades;
      const heldSlots = slot - t.entrySlot;
      if (ret >= TAKE_PROFIT || ret <= -STOP_LOSS || heldTrades >= MAX_HOLD_TRADES || heldSlots >= MAX_HOLD_SLOTS) {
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
      if (t === undefined || !t.snipeReady) continue;
      // The signal fires once, on the batch the 3rd trade arrives — evaluate
      // it now and clear it either way, so a stale coin is never chased.
      t.snipeReady = false;
      if (t.complete || t.bought || t.stage !== 0) continue;
      if (this.positions.has(e.mint)) continue;
      if (this.hasPending(e.mint, "buy")) continue;
      if (t.realQuote < MIN_REAL_RESERVE) continue;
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
    const msg = JSON.parse(line) as { type?: string };
    if (msg.type === "hello") {
      bot.onHello(msg as unknown as HelloMsg);
    } else if (msg.type === "batch") {
      const batch = msg as unknown as BatchMsg;
      const orders = bot.onBatch(batch);
      const reply = JSON.stringify({ type: "reply", seq: batch.seq, orders });
      await writeOut(reply + "\n");
    } else if (msg.type === "done") {
      done = true;
    } else {
      throw new Error(`unknown message type: ${String(msg.type)}`);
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
