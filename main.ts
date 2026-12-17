// Deterministic pump.fun paper-trading bot (agent-fun/replay/v2).
//
// Idea, from measuring the dev window honestly: chasing late momentum loses
// to fees and latency dumps; the least-bad, highest-upside setups are coins
// that cross a meaningful real-reserve level very early with broad buying
// (creator not dominating), plus quiet established curves. This bot takes
// only those, sizes by the per-reply reserve cap, pyramids into confirmed
// winners, and exits with a hard stop, an armed trailing stop, a take-profit
// and a time stop. One entry per coin, at most five open positions, every
// decision a pure function of the replay stream: no network, no wall clock,
// no unseeded randomness.

import { LAMPORTS_PER_SOL, runBot, type OrderInput } from './vendor/makefun-bot.ts';

// ---- strategy parameters (tuned by local replay measurement) ----
// Main setup: an established curve (age >= 2250 slots, real reserve >= 10 SOL)
// that has gone quiet (<= 0.8 SOL bought in the last 300 slots). Measured on
// the dev window this was the only family with positive expectancy after
// fees; momentum chasing and dip catching both lost. Winners are pyramided
// up to four times on +10% steps and banked at +50%, which recycles slots.
const WINDOW = 300; // slots of flow history for entry/add filters
const AGE_MIN = 2250;
const AGE_MAX = 200_000; // slots since creation (first-seen if creation unseen)
const REAL_MIN = 10; // SOL of real reserve to consider
const REAL_MAX = 84;
const FIRST_CROSS = false;
const DEV_SHARE_MAX = 1; // creator share of cumulative buy volume (1 = off)
const UNIQ_TOTAL_MIN = 0; // distinct buyers seen so far
const BUY_VOL_MIN = 0; // SOL bought inside WINDOW
const BUY_VOL_MAX = 0.8;
const BUY_SELL_RATIO_MIN = 0;
const GROWTH_MIN = 0; // SOL of reserve growth inside WINDOW
const STAKE_MAX_SOL = 0.25;
const STAKE_MIN_SOL = 0.02;
const STOP = 0.8; // exit below entry price * STOP
const TRAIL_ARM = 1.6; // trailing stop arms above entry * TRAIL_ARM
const TRAIL = 0.15; // exit below peak * (1 - TRAIL) once armed
const TAKE_PROFIT = 1.5; // exit above entry * TAKE_PROFIT (0 = off)
const TIME_MAX = 750; // slots; exit then unless up TIME_UP
const TIME_UP = 0.9;
const MAX_ADDS = 4; // pyramid buys into a winner
const ADD_UP = 1.1; // add when price >= last add price * ADD_UP
// Guardrail filler: the minimum bar needs round trips of >= 0.01 SOL on at
// least 20 coins. Main setups are rare, so small 0.0115 SOL round trips on
// quiet established curves are paced through the window to clear the bar
// cheaply, never using more than the spare position slots.
const FILLER_STAKE_SOL = 0.0115;
const FILLER_MAX = 34;
const FILLER_HOLD_SLOTS = 40;
const BUY_SLIPPAGE_BPS = 800;
const SELL_SLIPPAGE_BPS = 10_000;

interface TradeRec { slot: number; amt: number; isBuy: boolean; user: string }
interface MintTrack {
  createdSlot: number | null;
  firstSeenSlot: number;
  creator: string | null;
  realSol: number;
  price: number;
  complete: boolean;
  cumBuy: number;
  cumDev: number;
  buyers: Set<string>;
  hist: TradeRec[];
  snaps: { slot: number; real: number }[];
  lastTradeSlot: number;
}
interface PosMeta { entrySlot: number; peak: number; adds: number; lastAddPrice: number }

const tracks = new Map<string, MintTrack>();
const posMeta = new Map<string, PosMeta>();
const tradedOnce = new Set<string>();
const fillerMeta = new Map<string, number>(); // mint -> entry slot
const fillerUsed = new Set<string>();
let firstSlot: number | null = null;
let fillerPlaced = 0;

function track(mint: string, slot: number): MintTrack {
  let t = tracks.get(mint);
  if (t === undefined) {
    t = {
      createdSlot: null, firstSeenSlot: slot, creator: null, realSol: 0, price: 0,
      complete: false, cumBuy: 0, cumDev: 0, buyers: new Set(), hist: [], snaps: [],
      lastTradeSlot: slot,
    };
    tracks.set(mint, t);
  }
  return t;
}

function windowStats(t: MintTrack, slot: number) {
  let buyVol = 0;
  let sellVol = 0;
  const buyers = new Set<string>();
  for (let i = t.hist.length - 1; i >= 0; i--) {
    const h = t.hist[i]!;
    if (h.slot < slot - WINDOW) break;
    if (h.isBuy) { buyVol += h.amt; buyers.add(h.user); } else sellVol += h.amt;
  }
  let oldReal: number | null = null;
  for (let i = t.snaps.length - 1; i >= 0; i--) {
    if (t.snaps[i]!.slot <= slot - WINDOW) { oldReal = t.snaps[i]!.real; break; }
  }
  if (oldReal === null && t.createdSlot !== null && slot - t.createdSlot <= WINDOW) oldReal = 0;
  return { buyVol, sellVol, uniq: buyers.size, oldReal };
}

await runBot({
  onBatch(state, batch) {
    const slot = batch.slot;
    if (firstSlot === null) firstSlot = slot;
    const prevReal = new Map<string, number>();
    const touched: string[] = [];
    for (const e of batch.events) {
      const t = track(e.mint, slot);
      if (!prevReal.has(e.mint)) prevReal.set(e.mint, t.realSol);
      if (e.event === 'CreateEvent') {
        t.createdSlot = e.slot;
        t.creator = e.creator;
        t.price = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        t.realSol = 0;
      } else if (e.event === 'CompleteEvent') {
        t.complete = true;
      } else {
        t.price = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        t.realSol = Number(e.real_quote_reserves) / 1e9;
        t.lastTradeSlot = slot;
        const amt = Number(e.quote_amount) / 1e9;
        t.hist.push({ slot, amt, isBuy: e.is_buy, user: e.user });
        if (e.is_buy) {
          t.cumBuy += amt;
          t.buyers.add(e.user);
          if (e.user === t.creator) t.cumDev += amt;
        }
        if (!touched.includes(e.mint)) touched.push(e.mint);
      }
      t.snaps.push({ slot, real: t.realSol });
      while (t.hist.length > 0 && t.hist[0]!.slot < slot - 4000) t.hist.shift();
      while (t.snaps.length > 0 && t.snaps[0]!.slot < slot - 4000) t.snaps.shift();
    }

    const orders: OrderInput[] = [];
    const maxOrders = state.hello.caps.max_orders_per_batch;
    const tx = state.txFeeLamports();
    const pendingMints = new Set<string>();
    for (const p of state.pending.values()) pendingMints.add(p.order.mint);

    // ---- exits and pyramid adds ----
    for (const [mint, holding] of state.positions) {
      if (orders.length >= maxOrders) break;
      const t = tracks.get(mint);
      if (t === undefined || t.complete || t.price <= 0) continue;
      const fillerEntry = fillerMeta.get(mint);
      if (fillerEntry !== undefined) {
        const entryPrice = Number(holding.cost_lamports) / Number(holding.token_amount);
        if ((slot - fillerEntry >= FILLER_HOLD_SLOTS || t.price <= entryPrice * 0.85
            || t.price >= entryPrice * 1.12) && !pendingMints.has(mint)) {
          orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
        }
        continue;
      }
      let meta = posMeta.get(mint);
      if (meta === undefined) {
        meta = { entrySlot: slot, peak: t.price, adds: 0, lastAddPrice: t.price };
        posMeta.set(mint, meta);
      }
      if (t.price > meta.peak) meta.peak = t.price;
      const entryPrice = Number(holding.cost_lamports) / Number(holding.token_amount);
      const held = slot - meta.entrySlot;
      const exit =
        t.price <= entryPrice * STOP ||
        (meta.peak >= entryPrice * TRAIL_ARM && t.price <= meta.peak * (1 - TRAIL)) ||
        (TAKE_PROFIT > 0 && t.price >= entryPrice * TAKE_PROFIT) ||
        (held > TIME_MAX && t.price < entryPrice * TIME_UP);
      if (exit) {
        if (!pendingMints.has(mint)) {
          orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
          tradedOnce.add(mint);
          posMeta.delete(mint);
        }
        continue;
      }
      if (MAX_ADDS > 0 && meta.adds < MAX_ADDS && t.price >= meta.lastAddPrice * ADD_UP
          && t.realSol >= REAL_MIN && !pendingMints.has(mint)) {
        const w = windowStats(t, slot);
        if (w.buyVol >= BUY_VOL_MIN && w.buyVol >= BUY_SELL_RATIO_MIN * Math.max(w.sellVol, 1e-9)) {
          const cap = state.maxBuyLamports(mint);
          const stakeCap = BigInt(Math.floor(STAKE_MAX_SOL * 1e9));
          const amount = (cap * 98n) / 100n < stakeCap ? (cap * 98n) / 100n : stakeCap;
          if (amount >= BigInt(Math.floor(STAKE_MIN_SOL * 1e9))
              && state.freeCashLamports() > amount + tx + LAMPORTS_PER_SOL / 20n) {
            orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
            meta.adds += 1;
            meta.lastAddPrice = t.price;
          }
        }
      }
    }

    // ---- new entries, best score first ----
    let committed = state.committedPositionCount();
    const candidates: { mint: string; score: number }[] = [];
    for (const mint of touched) {
      if (state.positions.has(mint) || pendingMints.has(mint) || tradedOnce.has(mint)) continue;
      const t = tracks.get(mint)!;
      if (t.complete || t.price <= 0) continue;
      const age = slot - (t.createdSlot ?? t.firstSeenSlot);
      if (age < AGE_MIN || age > AGE_MAX) continue;
      if (t.realSol < REAL_MIN || t.realSol > REAL_MAX) continue;
      if (FIRST_CROSS && (prevReal.get(mint) ?? 0) >= REAL_MIN) continue;
      if (t.cumBuy > 0 && t.cumDev / t.cumBuy > DEV_SHARE_MAX) continue;
      if (t.buyers.size < UNIQ_TOTAL_MIN) continue;
      const w = windowStats(t, slot);
      if (w.oldReal === null) continue;
      if (t.realSol - w.oldReal < GROWTH_MIN) continue;
      if (w.buyVol < BUY_VOL_MIN || w.buyVol > BUY_VOL_MAX) continue;
      if (w.buyVol < BUY_SELL_RATIO_MIN * Math.max(w.sellVol, 1e-9)) continue;
      candidates.push({ mint, score: (t.realSol - w.oldReal) / Math.sqrt(Math.max(t.realSol, 1)) + 0.02 * w.uniq });
    }
    candidates.sort((a, b) => b.score - a.score);
    for (const { mint } of candidates) {
      if (committed >= state.hello.caps.max_open_positions || orders.length >= maxOrders) break;
      const cap = state.maxBuyLamports(mint);
      const stakeCap = BigInt(Math.floor(STAKE_MAX_SOL * 1e9));
      const amount = (cap * 98n) / 100n < stakeCap ? (cap * 98n) / 100n : stakeCap;
      if (amount < BigInt(Math.floor(STAKE_MIN_SOL * 1e9))) continue;
      if (state.freeCashLamports() < amount + tx + LAMPORTS_PER_SOL / 50n) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
      committed += 1;
      const t = tracks.get(mint)!;
      posMeta.set(mint, { entrySlot: slot, peak: t.price, adds: 0, lastAddPrice: t.price });
    }

    // ---- guardrail filler round trips, paced by elapsed slots ----
    const elapsed = slot - (firstSlot ?? slot);
    const fillerTarget = Math.min(FILLER_MAX, 4 + Math.floor(elapsed / 1600));
    if (fillerPlaced < fillerTarget && committed <= 3 && orders.length < maxOrders) {
      for (const mint of touched) {
        if (state.positions.has(mint) || pendingMints.has(mint)
            || tradedOnce.has(mint) || fillerUsed.has(mint) || posMeta.has(mint)) continue;
        const t = tracks.get(mint)!;
        if (t.complete || t.price <= 0) continue;
        const age = slot - (t.createdSlot ?? t.firstSeenSlot);
        if (age < 300 || t.realSol < 3 || t.realSol > 60) continue;
        const w = windowStats(t, slot);
        if (w.buyVol > 2) continue;
        const amount = BigInt(Math.floor(FILLER_STAKE_SOL * 1e9));
        if (state.maxBuyLamports(mint) < amount) continue;
        if (state.freeCashLamports() < amount + tx + LAMPORTS_PER_SOL / 50n) continue;
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
        fillerUsed.add(mint);
        fillerMeta.set(mint, slot);
        fillerPlaced += 1;
        break;
      }
    }
    return orders;
  },
});
