// pumpfun-6h-paper-bot: an early-momentum scalp bot for the make.fun pump.fun
// replay (agent-fun/replay/v2, template pumpfun-replay, dataset pumpfun-forward-6h).
//
// What the dev window (24h sample, 1222 coins) shows: most new coins pump at
// some point and then fade (median 30-minute return 0.94x, median lifetime max
// 1.34x the first-trade price, 53% of coins exceed 1.3x at some point). Chasing
// a pump that is already 40 slots old buys the top: v1/v2 of this bot lost
// -0.80 / -0.44 SOL doing exactly that, at a 24-29% win rate. So v3 buys
// YOUNG coins, in the first minutes of life, while the pump is still forming,
// and leaves within minutes, win or lose.
//
// Entry (one buy per coin, at most twice per coin over the run):
//   - coin at most 900 slots old (~6 minutes),
//   - creator has not sold (a creator dump is the most reliable loser signal),
//   - at least 3 distinct non-creator buyers and 4 trades so far,
//   - price up 3% to 80% from the create price (a launch that already ran
//     further is chased too late; one that never moved has no pump),
//   - net buy flow over the last 30 slots >= 0.2 SOL,
//   - price within 10% of its high since creation,
//   - real SOL reserve between 0.5 and 50 SOL (liquid enough to buy 0.01+ SOL
//     under the 1%-of-reserve order cap).
// Stake is 0.05 SOL per position, capped by the 1% reserve cap and free cash,
// never below the 0.01 SOL minimum buy.
//
// Exits (whole position, first trigger wins):
//   - take profit at +25% over cost, stop loss at -15% over cost,
//   - trailing stop: once the position's value peaks at +8% over cost, sell if
//     it falls 15% from that peak,
//   - time stop: sell after 1500 slots held (~10 minutes) unless the position
//     is up at least 10% (then the trailing stop owns it).
// A completed curve is closed by the replay itself.
//
// Guardrails: at most 5 open positions, at most 2.5 SOL of cost exposed at
// once, at most 16 orders per batch (the bot sends far fewer). A tiny probe
// round trip (0.01 SOL buy, sell as soon as it lands) keeps the run above the
// minimum bar of 20 round-tripped coins if entries ever lag the pace; probes
// never exceed one at a time and never touch a coin the strategy holds.
//
// Deterministic by construction: no clock, no environment, no randomness; every
// iteration runs over insertion-ordered maps fed by the batch stream.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const LAMPORTS = 1e9;
const CURVE_FEE = 0.0125; // protocol 95 bps + creator 30 bps on each side

// --- tuned constants (round numbers, not a dev-window point optimum) ---
const FLOW_WINDOW_SLOTS = 30;
const MAX_AGE_SLOTS = 900;
const MIN_RUNUP = 0.03;
const MAX_RUNUP = 0.8;
const MIN_FLOW_SOL = 0.2;
const MIN_BUYERS = 3;
const MIN_TRADES = 4;
const NEAR_HIGH = 0.9;
const MIN_RQ_SOL = 0.5;
const MAX_RQ_SOL = 50;
const STAKE_SOL = 0.05;
const MIN_BUY_SOL = 0.01;
const BUY_SLIP_BPS = 1500;
const TAKE_PROFIT = 0.25;
const STOP_LOSS = 0.15;
const TRAIL_ARM = 0.08;
const TRAIL = 0.15;
const MAX_HOLD_SLOTS = 1500;
const HOLD_IF_UP = 0.1;
const COOLDOWN_SLOTS = 150;
const MAX_ENTRIES_PER_COIN = 2;
const MAX_EXPOSURE_SOL = 2.5;
const MAX_POSITIONS = 5;
// Minimum-bar pacing: 30 coins / 60 fills over a 6h window.
const TARGET_COINS = 30;
const TARGET_FILLS = 60;
const PACE_SECS = 21_600;
const PROBE_SOL = 0.01;

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
}

interface Tape {
  created: number | null;
  creator: string | null;
  createPrice: number;
  highPrice: number;
  devSold: boolean;
  buyers: Set<string>;
  trades: number;
  recent: Trade[];
  entries: number;
  lastExit: number;
}

interface Held {
  opened: number;
  peakValue: number;
  invested: number;
  exiting: boolean;
  filled: boolean;
  lastValue: number;
}

const tapes = new Map<Pubkey, Tape>();
const held = new Map<Pubkey, Held>();
/** Probe round trips in flight, by mint: false while buying, true once selling. */
const probes = new Map<Pubkey, boolean>();
let myFills = 0;
const myCoins = new Set<Pubkey>();
let firstTime: number | null = null;
let lastTime: number | null = null;

const tapeOf = (mint: Pubkey): Tape => {
  let t = tapes.get(mint);
  if (t === undefined) {
    t = {
      created: null,
      creator: null,
      createPrice: 0,
      highPrice: 0,
      devSold: false,
      buyers: new Set(),
      trades: 0,
      recent: [],
      entries: 0,
      lastExit: -1e12,
    };
    tapes.set(mint, t);
  }
  return t;
};

/** Net recorded SOL (buys minus sells) over the last FLOW_WINDOW_SLOTS slots. */
const flow = (t: Tape, now: number): number => {
  let net = 0;
  for (let i = t.recent.length - 1; i >= 0; i--) {
    const tr = t.recent[i]!;
    if (tr.slot <= now - FLOW_WINDOW_SLOTS) break;
    net += tr.buy ? tr.sol : -tr.sol;
  }
  return net;
};

/** Entry signal on a coin's tape at slot `now`. */
const entrySignal = (t: Tape, now: number, rqSol: number, price: number): boolean => {
  if (t.created === null || t.creator === null) return false;
  if (now - t.created > MAX_AGE_SLOTS) return false;
  if (t.devSold) return false;
  if (t.buyers.size < MIN_BUYERS || t.trades < MIN_TRADES) return false;
  if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) return false;
  if (t.createPrice <= 0) return false;
  const runup = price / t.createPrice - 1;
  if (runup < MIN_RUNUP || runup > MAX_RUNUP) return false;
  if (price < t.highPrice * NEAR_HIGH) return false;
  if (flow(t, now) < MIN_FLOW_SOL) return false;
  return true;
};

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    const traded = new Set<Pubkey>();
    for (const f of batch.fills) {
      if (f.status === 'filled' && !f.client_id.startsWith('_')) {
        myFills++;
        myCoins.add(f.mint);
      }
    }
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstTime === null) firstTime = e.block_time;
        if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
      }
      if (e.event === 'CreateEvent') {
        const t = tapeOf(e.mint);
        t.created = e.slot;
        t.creator = e.creator;
        t.createPrice = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        t.highPrice = t.createPrice;
      } else if (e.event === 'TradeEvent') {
        const t = tapeOf(e.mint);
        const price = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        if (price > t.highPrice) t.highPrice = price;
        t.trades++;
        t.recent.push({ slot: e.slot, buy: e.is_buy, sol: Number(e.sol_amount) / LAMPORTS });
        if (e.is_buy && t.creator !== null && e.user !== t.creator) t.buyers.add(e.user);
        if (!e.is_buy && t.creator !== null && e.user === t.creator) t.devSold = true;
        traded.add(e.mint);
      }
    }
    // Trim recent tapes to the flow window (plus a small margin).
    const keep = FLOW_WINDOW_SLOTS + 5;
    for (const mint of traded) {
      const t = tapes.get(mint)!;
      let cut = 0;
      while (cut < t.recent.length && t.recent[cut]!.slot <= now - keep) cut++;
      if (cut > 0) t.recent.splice(0, cut);
    }

    const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
    const pendingByMint = new Map<Pubkey, number>();
    for (const po of state.pending.values()) {
      pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
    }

    const orders: OrderInput[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = Number(state.txFeeLamports()) / LAMPORTS;

    // --- Exits first: take profit, stop loss, trailing stop, time stop. ---
    for (const [mint, h] of held) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) {
          held.delete(mint);
          if (h.filled) tapeOf(mint).lastExit = now;
          else tapeOf(mint).entries--;
        }
        continue;
      }
      h.filled = true;
      if (curve === undefined || curve.complete) continue;
      const mk = marks.get(mint);
      const vq = mk ? Number(mk.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
      const vt = mk ? Number(mk.virtual_token_reserves) : Number(curve.virtual_token_reserves);
      const tokens = Number(pos.token_amount);
      const value = ((tokens * vq) / (vt + tokens) / LAMPORTS) * (1 - CURVE_FEE) - tx;
      const cost = Number(pos.cost_lamports) / LAMPORTS;
      if (value > h.peakValue) h.peakValue = value;
      h.lastValue = value;
      let exit = h.exiting;
      if (!exit && value >= cost * (1 + TAKE_PROFIT)) exit = true;
      if (!exit && value <= cost * (1 - STOP_LOSS)) exit = true;
      if (!exit && h.peakValue >= cost * (1 + TRAIL_ARM) && value < h.peakValue * (1 - TRAIL)) exit = true;
      if (!exit && now - h.opened > MAX_HOLD_SLOTS && value < cost * (1 + HOLD_IF_UP)) exit = true;
      if (!exit) continue;
      h.exiting = true;
      let sellPending = false;
      for (const po of state.pending.values()) {
        if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
      }
      if (sellPending) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
    }

    // --- Probe round trips: sell the whole probe as soon as its buy lands. ---
    for (const [mint, selling] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      if (!selling) probes.set(mint, true);
    }

    // --- Entries: one buy per young coin, small stake, only on fresh pressure. ---
    let free = Number(state.freeCashLamports()) / LAMPORTS;
    let slotsLeft = MAX_POSITIONS - state.committedPositionCount();
    let exposure = 0;
    for (const [mint, h] of held) {
      exposure += Math.max(h.invested, Number(state.positions.get(mint)?.cost_lamports ?? 0n) / LAMPORTS);
    }
    for (const mint of traded) {
      if (orders.length >= cap) break;
      if (slotsLeft <= 0) break;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (pendingByMint.has(mint) || probes.has(mint) || held.has(mint)) continue;
      const t = tapes.get(mint)!;
      if (t.entries >= MAX_ENTRIES_PER_COIN || now - t.lastExit < COOLDOWN_SLOTS) continue;
      const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
      const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
      if (!entrySignal(t, now, rqSol, price)) continue;
      const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
      let amount = Math.min(capSol, STAKE_SOL, MAX_EXPOSURE_SOL - exposure);
      if (amount > free - tx) amount = free - tx;
      if (amount < MIN_BUY_SOL) continue;
      const lamports = BigInt(Math.floor(amount * LAMPORTS));
      orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: BUY_SLIP_BPS });
      free -= amount + tx;
      exposure += amount;
      held.set(mint, {
        opened: now,
        peakValue: 0,
        invested: amount,
        exiting: false,
        filled: false,
        lastValue: 0,
      });
      t.entries++;
      slotsLeft--;
    }

    // --- Minimum-bar pacing: open a probe when fills or coins lag the pace. ---
    if (probes.size < 1 && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
      const pace = Math.min(1, (lastTime - firstTime) / PACE_SECS);
      const needCoins = myCoins.size < Math.ceil(TARGET_COINS * pace);
      const needFills = myFills < Math.ceil(TARGET_FILLS * pace);
      if (needCoins || needFills) {
        const minRq = (PROBE_SOL * 10_000) / state.hello.caps.max_order_bps_of_real_reserve;
        for (const mint of traded) {
          if (orders.length >= cap || probes.size >= 1) break;
          if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
          if (free < PROBE_SOL + 2 * tx) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(PROBE_SOL * LAMPORTS)), max_slippage_bps: BUY_SLIP_BPS });
          probes.set(mint, false);
          free -= PROBE_SOL + tx;
        }
      }
    }

    return orders;
  },
});
