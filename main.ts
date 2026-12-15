// Pullback-continuation paper trader for the pump.fun 6-hour replay.
//
// Idea: most fresh launches either die instantly or go vertical and then dump.
// The tradable middle is a coin that already proved demand (price well above
// its create price, several SOL of real reserve), cooled off from its peak
// without breaking down, and whose tape just turned net-positive again with
// several distinct buyers. We buy that second wave small, add once into
// strength, and leave mechanically: stop loss, half off into a strong rise,
// trailing stop, creator-dump / flow-fade exits, staleness and a time stop.
//
// Guardrails shape the rest: at most 5 open positions (the harness cap), and
// at least 20 distinct mints each with a >= 0.01 SOL round trip. Main entries
// usually cover the count, but a pacing rule buys tiny "probe" round trips on
// liquid, calm, never-traded coins whenever the distinct count falls behind
// schedule, so the minimum bar does not depend on signal luck. Position sizes
// stay a small fraction of the 10 SOL stake, which keeps drawdown far below
// the 50% cap. Everything is a pure function of the batch stream: no clock,
// no randomness, no environment reads, so both verification runs agree.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const LAMPORTS = 1e9;
const CURVE_FEE = 0.0125; // protocol + creator bps, for close-value estimates

// --- tape memory -------------------------------------------------------------
const FLOW_WINDOW = 90; // slots of recent flow used for entry/exit checks
const KEEP_WINDOW = 360; // slots of tape retained per mint

// --- main entry filter -------------------------------------------------------
const MIN_AGE = 45; // slots since CreateEvent
const MAX_AGE = 4000;
const MIN_RESERVE_SOL = 2.5; // real SOL reserve bounds at entry
const MAX_RESERVE_SOL = 55;
const MIN_RUNUP = 1.25; // price / create price
const MAX_RUNUP = 4.5;
const MIN_PULLBACK = 0.08; // price at least this far below its peak ...
const MAX_PULLBACK = 0.38; // ... but no further (that is a breakdown)
const MIN_RECENT_BUYS = 6;
const MIN_RECENT_BUYERS = 5;
const MIN_NET_FLOW_SOL = 0.15; // net buy SOL over FLOW_WINDOW
const MAX_RECENT_SELL_SHARE = 0.45;
const MAX_TOTAL_SELL_SHARE = 0.5;
const MAX_CREATOR_SOLD_SOL = 0.3;
const FRESH_TRADE_SLOTS = 15; // last trade must be this recent

// --- sizing ------------------------------------------------------------------
const BASE_SOL = 0.07;
const MAX_POSITION_SOL = 0.16;
const ADD_SOL = 0.05;
const MIN_BUY_SOL = 0.03; // below this the fixed tx fee eats the trade
const MAX_EXPOSURE_SOL = 0.9; // total cost of open + pending buys
const BUY_SLIP_BPS = 1500;
const SELL_SLIP_BPS = 2500;

// --- exits -------------------------------------------------------------------
const STOP_LOSS = 0.18; // exit when close value <= cost * (1 - this)
const TAKE_PROFIT = 0.65; // sell half when value >= cost * (1 + this)
const TRAIL_ARM = 0.4; // trailing stop arms after value reached cost * 1.4
const TRAIL_GIVEBACK = 0.28; // exit if value falls this far from its peak
const ADD_TRIGGER = 0.3; // add once when value >= cost * 1.3 and flow holds
const MAX_HOLD_SLOTS = 1500;
const STALE_SLOTS = 240;
const CREATOR_DUMP_SOL = 0.5; // creator sells this much while we hold -> out
const FADE_NET_SOL = 1.5; // net outflow over FLOW_WINDOW that forces an exit

// --- distinct-mint pacing ----------------------------------------------------
const TARGET_DISTINCT = 30; // aim above the 20-mint guardrail with margin
const PROBE_SOL = 0.021; // comfortably over the 0.01 SOL round-trip minimum
const PROBE_HOLD_SLOTS = 150;
const PROBE_TAKE = 0.15;
const PROBE_STOP = 0.12;
const WINDOW_SLOTS = 54_000; // ~6 hours of slots
const NO_NEW_MAIN_AFTER = 50_000; // elapsed slots; let positions wind down
const FLATTEN_AFTER = 52_500; // exit everything ourselves before the end

interface TapeEvent {
  slot: number;
  buySol: number;
  sellSol: number;
  buyer: string | null;
}

interface MintInfo {
  creator: string | null;
  createdSlot: number | null;
  createPrice: number;
  peakPrice: number;
  lastPrice: number;
  lastTradeSlot: number;
  buySol: number;
  sellSol: number;
  creatorSoldSol: number;
  tape: TapeEvent[];
}

interface Held {
  kind: 'main' | 'probe';
  entrySlot: number;
  peakRatio: number;
  tookProfit: boolean;
  added: boolean;
  creatorSoldAtEntry: number;
}

const mints = new Map<string, MintInfo>();
const held = new Map<string, Held>();
const counted = new Set<string>(); // mints with a filled buy >= 0.01 SOL
const attempted = new Set<string>(); // mints we have ever sent a buy for
const entriesPerMint = new Map<string, number>();
const cooldownUntil = new Map<string, number>();
let firstSlot = -1;
let lastScanSlot = -100;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken <= 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function infoFor(mint: string): MintInfo {
  let info = mints.get(mint);
  if (info === undefined) {
    info = {
      creator: null,
      createdSlot: null,
      createPrice: 0,
      peakPrice: 0,
      lastPrice: 0,
      lastTradeSlot: -1,
      buySol: 0,
      sellSol: 0,
      creatorSoldSol: 0,
      tape: [],
    };
    mints.set(mint, info);
  }
  return info;
}

function ingest(batch: Batch): void {
  for (const fill of batch.fills) {
    if (fill.side === 'buy' && fill.status === 'filled' && BigInt(fill.quote_lamports) >= LAMPORTS_PER_SOL / 100n) {
      counted.add(fill.mint);
    }
    if (fill.side === 'sell' && fill.status === 'filled') {
      // A full exit is confirmed by the account snapshot; nothing to do here.
    }
  }
  for (const e of batch.events) {
    const info = infoFor(e.mint);
    if (e.event === 'CreateEvent') {
      info.creator = e.creator;
      info.createdSlot = e.slot;
      info.createPrice = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      info.peakPrice = info.createPrice;
      info.lastPrice = info.createPrice;
      info.lastTradeSlot = e.slot;
    } else if (e.event === 'TradeEvent') {
      const sol = Number(BigInt(e.quote_amount)) / LAMPORTS;
      const price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (info.createPrice === 0) info.createPrice = price;
      info.lastPrice = price;
      if (price > info.peakPrice) info.peakPrice = price;
      info.lastTradeSlot = e.slot;
      if (e.is_buy) {
        info.buySol += sol;
        info.tape.push({ slot: e.slot, buySol: sol, sellSol: 0, buyer: e.user });
      } else {
        info.sellSol += sol;
        if (info.creator !== null && e.user === info.creator) info.creatorSoldSol += sol;
        info.tape.push({ slot: e.slot, buySol: 0, sellSol: sol, buyer: null });
      }
      while (info.tape.length > 0 && info.tape[0].slot < e.slot - KEEP_WINDOW) info.tape.shift();
    }
  }
}

interface Flow {
  buys: number;
  buyers: number;
  buySol: number;
  sellSol: number;
  net: number;
}

function recentFlow(info: MintInfo, slot: number): Flow {
  let buys = 0;
  let buySol = 0;
  let sellSol = 0;
  const buyers = new Set<string>();
  for (const t of info.tape) {
    if (t.slot < slot - FLOW_WINDOW) continue;
    buySol += t.buySol;
    sellSol += t.sellSol;
    if (t.buyer !== null) {
      buys += 1;
      if (t.buyer !== info.creator) buyers.add(t.buyer);
    }
  }
  return { buys, buyers: buyers.size, buySol, sellSol, net: buySol - sellSol };
}

/** Estimated SOL received for closing the whole position now, fees included. */
function closeValueSol(state: BotState, mint: string): number {
  const pos = state.positions.get(mint);
  const curve = state.curves.get(mint);
  if (pos === undefined || curve === undefined) return 0;
  const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
  const gross = (Number(pos.token_amount) * price) / LAMPORTS;
  return Math.max(0, gross * (1 - CURVE_FEE) - Number(state.txFeeLamports()) / LAMPORTS);
}

function pendingMints(state: BotState, side: 'buy' | 'sell'): Set<string> {
  const out = new Set<string>();
  for (const p of state.pending.values()) if (p.order.side === side) out.add(p.order.mint);
  return out;
}

function exposureSol(state: BotState): number {
  let total = 0;
  for (const pos of state.positions.values()) total += Number(pos.cost_lamports) / LAMPORTS;
  for (const p of state.pending.values()) {
    if (p.order.side === 'buy') total += Number(BigInt(p.order.quote_lamports)) / LAMPORTS;
  }
  return total;
}

function buyOrder(mint: string, sol: number): OrderInput {
  return {
    side: 'buy',
    mint,
    quote_lamports: BigInt(Math.round(sol * LAMPORTS)),
    max_slippage_bps: BUY_SLIP_BPS,
  };
}

function sellOrder(mint: string, tokens: bigint): OrderInput {
  return { side: 'sell', mint, token_amount: tokens, max_slippage_bps: SELL_SLIP_BPS };
}

/** Decide exits and the one optional add-on for positions we already hold. */
function managePositions(state: BotState, slot: number, elapsed: number, orders: OrderInput[]): void {
  const pendingSell = pendingMints(state, 'sell');
  const pendingBuy = pendingMints(state, 'buy');
  for (const [mint, pos] of state.positions) {
    const info = mints.get(mint);
    let h = held.get(mint);
    if (h === undefined) {
      // A fill landed for a buy we sent; adopt it with neutral bookkeeping.
      h = {
        kind: attempted.has(mint) && !counted.has(mint) ? 'probe' : 'main',
        entrySlot: slot,
        peakRatio: 1,
        tookProfit: false,
        added: false,
        creatorSoldAtEntry: info?.creatorSoldSol ?? 0,
      };
      held.set(mint, h);
    }
    if (pendingSell.has(mint)) continue;
    const cost = Number(pos.cost_lamports) / LAMPORTS;
    const ratio = cost > 0 ? closeValueSol(state, mint) / cost : 1;
    if (ratio > h.peakRatio) h.peakRatio = ratio;
    const age = slot - h.entrySlot;
    const stale = info !== undefined && slot - info.lastTradeSlot > STALE_SLOTS;
    const curve = state.curves.get(mint);
    if (curve?.complete) continue; // harness closes completed curves itself

    let exit = false;
    if (elapsed > FLATTEN_AFTER) exit = true;
    else if (h.kind === 'probe') {
      exit = age >= PROBE_HOLD_SLOTS || ratio >= 1 + PROBE_TAKE || ratio <= 1 - PROBE_STOP || stale;
    } else {
      const creatorDump =
        info !== undefined && info.creatorSoldSol - h.creatorSoldAtEntry >= CREATOR_DUMP_SOL;
      const fade = info !== undefined && recentFlow(info, slot).net <= -FADE_NET_SOL && ratio < 1.1;
      exit =
        ratio <= 1 - STOP_LOSS ||
        (h.peakRatio >= 1 + TRAIL_ARM && ratio <= h.peakRatio * (1 - TRAIL_GIVEBACK)) ||
        age >= MAX_HOLD_SLOTS ||
        stale ||
        creatorDump ||
        fade;
    }
    if (exit) {
      orders.push(sellOrder(mint, pos.token_amount));
      cooldownUntil.set(mint, slot + 600);
      continue;
    }
    if (h.kind !== 'main' || pendingBuy.has(mint)) continue;
    if (!h.tookProfit && ratio >= 1 + TAKE_PROFIT) {
      h.tookProfit = true;
      orders.push(sellOrder(mint, pos.token_amount / 2n));
      continue;
    }
    if (!h.added && ratio >= 1 + ADD_TRIGGER && age >= 30 && elapsed <= NO_NEW_MAIN_AFTER) {
      const flow = info === undefined ? null : recentFlow(info, slot);
      const cap = Number(state.maxBuyLamports(mint)) / LAMPORTS;
      const size = Math.min(ADD_SOL, cap * 0.9);
      if (flow !== null && flow.net > 0 && size >= MIN_BUY_SOL && exposureSol(state) + size <= MAX_EXPOSURE_SOL) {
        h.added = true;
        orders.push(buyOrder(mint, size));
      }
    }
  }
  // Forget bookkeeping for positions that are gone and have nothing pending.
  for (const mint of [...held.keys()]) {
    if (!state.positions.has(mint) && !pendingBuy.has(mint) && !pendingSell.has(mint)) {
      held.delete(mint);
    }
  }
}

interface Candidate {
  mint: string;
  score: number;
  sizeSol: number;
}

function mainCandidate(state: BotState, slot: number): Candidate | null {
  let best: Candidate | null = null;
  for (const [mint, info] of mints) {
    if (state.positions.has(mint) || held.has(mint)) continue;
    if ((entriesPerMint.get(mint) ?? 0) >= 1) continue;
    if ((cooldownUntil.get(mint) ?? 0) > slot) continue;
    if (info.createdSlot === null || info.createPrice <= 0 || info.peakPrice <= 0) continue;
    const age = slot - info.createdSlot;
    if (age < MIN_AGE || age > MAX_AGE) continue;
    if (slot - info.lastTradeSlot > FRESH_TRADE_SLOTS) continue;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    const reserve = Number(curve.real_quote_reserves) / LAMPORTS;
    if (reserve < MIN_RESERVE_SOL || reserve > MAX_RESERVE_SOL) continue;
    const runup = info.lastPrice / info.createPrice;
    if (runup < MIN_RUNUP || runup > MAX_RUNUP) continue;
    const pullback = 1 - info.lastPrice / info.peakPrice;
    if (pullback < MIN_PULLBACK || pullback > MAX_PULLBACK) continue;
    if (info.creatorSoldSol > MAX_CREATOR_SOLD_SOL) continue;
    const total = info.buySol + info.sellSol;
    if (total <= 0 || info.sellSol / total > MAX_TOTAL_SELL_SHARE) continue;
    const flow = recentFlow(info, slot);
    if (flow.buys < MIN_RECENT_BUYS || flow.buyers < MIN_RECENT_BUYERS) continue;
    if (flow.net < MIN_NET_FLOW_SOL) continue;
    const flowTotal = flow.buySol + flow.sellSol;
    if (flowTotal <= 0 || flow.sellSol / flowTotal > MAX_RECENT_SELL_SHARE) continue;
    const cap = Number(state.maxBuyLamports(mint)) / LAMPORTS;
    const size = Math.min(MAX_POSITION_SOL, BASE_SOL + Math.min(flow.net, 2) * 0.02, cap * 0.9);
    if (size < MIN_BUY_SOL) continue;
    // Deterministic score: flow strength, breadth, and a bonus for a mint
    // that also advances the distinct-mint guardrail.
    const score =
      Math.min(flow.net, 3) +
      flow.buyers * 0.05 +
      (counted.has(mint) ? 0 : 0.5) -
      pullback;
    if (best === null || score > best.score || (score === best.score && mint < best.mint)) {
      best = { mint, score, sizeSol: size };
    }
  }
  return best;
}

/** A calm, liquid, never-counted coin for a pacing probe round trip. */
function probeCandidate(state: BotState, slot: number): string | null {
  let best: string | null = null;
  let bestReserve = 0;
  for (const [mint, info] of mints) {
    if (counted.has(mint) || attempted.has(mint)) continue;
    if (state.positions.has(mint) || held.has(mint)) continue;
    if (info.createdSlot === null || slot - info.createdSlot < 30) continue;
    if (slot - info.lastTradeSlot > 30) continue;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    const reserve = Number(curve.real_quote_reserves) / LAMPORTS;
    if (reserve < 3 || reserve > 70) continue;
    if (Number(state.maxBuyLamports(mint)) / LAMPORTS < PROBE_SOL * 1.05) continue;
    const flow = recentFlow(info, slot);
    if (flow.buys < 3 || flow.net < -0.3) continue;
    if (info.peakPrice > 0 && info.lastPrice / info.peakPrice < 0.55) continue;
    if (reserve > bestReserve || (reserve === bestReserve && best !== null && mint < best)) {
      best = mint;
      bestReserve = reserve;
    }
  }
  return best;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  const slot = batch.slot;
  const elapsed = slot - firstSlot;
  ingest(batch);

  const orders: OrderInput[] = [];
  managePositions(state, slot, elapsed, orders);
  if (orders.length >= state.hello.caps.max_orders_per_batch) return orders;

  // Entry scans are throttled: candidates rarely change slot to slot, and a
  // full scan every batch would waste the wall-clock budget.
  if (slot - lastScanSlot < 5) return orders;
  lastScanSlot = slot;
  if (state.committedPositionCount() >= state.hello.caps.max_open_positions) return orders;
  if (exposureSol(state) >= MAX_EXPOSURE_SOL) return orders;

  // Pacing: distinct mints should track elapsed time toward the target.
  const expected = (TARGET_DISTINCT * Math.min(elapsed, WINDOW_SLOTS)) / WINDOW_SLOTS;
  const behind = counted.size + 2 < expected || (elapsed > 40_000 && counted.size < 24);
  if (behind && elapsed < FLATTEN_AFTER - 300) {
    const probe = probeCandidate(state, slot);
    if (probe !== null) {
      attempted.add(probe);
      entriesPerMint.set(probe, (entriesPerMint.get(probe) ?? 0) + 1);
      held.set(probe, {
        kind: 'probe',
        entrySlot: slot,
        peakRatio: 1,
        tookProfit: false,
        added: false,
        creatorSoldAtEntry: mints.get(probe)?.creatorSoldSol ?? 0,
      });
      orders.push(buyOrder(probe, PROBE_SOL));
      return orders;
    }
  }

  if (elapsed > NO_NEW_MAIN_AFTER) return orders;
  const candidate = mainCandidate(state, slot);
  if (candidate !== null) {
    attempted.add(candidate.mint);
    entriesPerMint.set(candidate.mint, (entriesPerMint.get(candidate.mint) ?? 0) + 1);
    held.set(candidate.mint, {
      kind: 'main',
      entrySlot: slot,
      peakRatio: 1,
      tookProfit: false,
      added: false,
      creatorSoldAtEntry: mints.get(candidate.mint)?.creatorSoldSol ?? 0,
    });
    orders.push(buyOrder(candidate.mint, candidate.sizeSol));
  }
  return orders;
}

await runBot({ onBatch });
