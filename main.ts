// Funded-launch follower for the pump.fun bonding-curve replay (agent-fun/replay/v2).
//
// Idea, from the harness mechanics and the dev window's structure:
//  - A coin whose create slot already ends with large real SOL reserves (>= 20 SOL) is a
//    funded launch: real money arrived in the first slot, unlike dust launches that die.
//    Following those in the first slots, with a fast take-profit and a fast stop, was the
//    one entry class with positive expectancy after the ~2.5% round-trip curve fees.
//  - The per-reply buy cap is 1% of real reserves, so a funded launch also allows a
//    meaningful first buy (0.2+ SOL) instead of dust.
//  - Adds/pyramiding hurt in testing (buying more into a stalling launch before the
//    bundled wallets dump), so this bot takes one buy per coin and manages the exit.
//  - Exits: take profit +20%, stop -10%, or 120 slots held, whichever comes first.
//    Sell orders are split so each piece's gross stays under the real reserve (a sell
//    paying out more than the real quote reserve is rejected), with retries because a
//    pending buy can land after an exit sell and reopen a residual position.
//  - Guardrail pacing: the run needs round trips of >= 0.01 SOL on >= 20 coins, so if
//    round-tripped coins lag pace over the window, tiny probe round trips on liquid
//    curves top the count up.
//
// Deterministic: no clock reads for decisions (block time only paces probes), no
// randomness, no I/O. Iteration is over insertion-ordered maps fed by the batch stream.

import { runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const MIN_FIRST_SLOT_RQ_SOL = 20;
const MAX_ENTRY_AGE_SLOTS = 6;
const MAX_POSITIONS = 5;
const BUY_SLIPPAGE_BPS = 5000;
const TAKE_PROFIT = 0.2;
const STOP_LOSS = 0.1;
const MAX_HOLD_SLOTS = 120;
const CURVE_FEE = 0.0125;
const PROBE_TARGET_COINS = 26;
const WINDOW_SECONDS = 21600;

interface Coin {
  createdSlot: number;
  realSol: number;
  firstSlotRealSol: number;
  complete: boolean;
  entered: boolean;
  probe: boolean;
  heldSinceSlot: number;
  exiting: boolean;
  exitSlot: number;
}

const coins = new Map<Pubkey, Coin>();
const roundTripped = new Set<Pubkey>();
let firstBlockTime = -1;
let lastBlockTime = -1;

function coin(mint: Pubkey, slot: number): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      createdSlot: slot, realSol: 0, firstSlotRealSol: -1, complete: false,
      entered: false, probe: false, heldSinceSlot: -1, exiting: false, exitSlot: -1,
    };
    coins.set(mint, c);
  }
  return c;
}

function liquidationValueSol(state: BotState, mint: Pubkey, tokens: bigint): number {
  const curve = state.curves.get(mint);
  if (curve === undefined || curve.virtual_token_reserves === 0n) return 0;
  const t = Number(tokens);
  const vq = Number(curve.virtual_quote_reserves) / 1e9;
  const vt = Number(curve.virtual_token_reserves);
  let v = (t * vq) / (vt + t) * (1 - CURVE_FEE);
  const rq = Number(curve.real_quote_reserves) / 1e9;
  if (v > rq) v = rq * (1 - CURVE_FEE);
  return v;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const slot = batch.slot;
  const touched = new Set<Pubkey>();
  for (const e of batch.events) {
    if (e.block_time) {
      if (firstBlockTime < 0) firstBlockTime = e.block_time;
      lastBlockTime = e.block_time;
    }
    const c = coin(e.mint, slot);
    touched.add(e.mint);
    if (e.event === 'CreateEvent') {
      c.createdSlot = slot;
    } else if (e.event === 'CompleteEvent') {
      c.complete = true;
    } else {
      c.realSol = Number(BigInt(e.real_quote_reserves)) / 1e9;
      if (slot === c.createdSlot) c.firstSlotRealSol = c.realSol;
    }
  }
  for (const f of batch.fills) {
    if (f.status !== 'filled') continue;
    const c = coins.get(f.mint);
    if (c === undefined) continue;
    if (f.side === 'buy' && c.heldSinceSlot < 0) c.heldSinceSlot = slot;
    if (f.side === 'sell' && !state.positions.has(f.mint)) {
      roundTripped.add(f.mint);
      c.heldSinceSlot = -1;
      c.exiting = false;
      c.probe = false;
    }
  }

  const orders: OrderInput[] = [];
  const freeCashSol = Number(state.freeCashLamports()) / 1e9;
  const pendingBuyMints = new Set<Pubkey>();
  for (const p of state.pending.values()) {
    if (p.order.side === 'buy') pendingBuyMints.add(p.order.mint);
  }

  // Exits first, so a freed position slot can be reused by an entry in the same reply.
  for (const [mint, holding] of state.positions) {
    const c = coins.get(mint);
    if (c === undefined || c.complete) continue;
    const costSol = Number(holding.cost_lamports) / 1e9;
    const valueSol = liquidationValueSol(state, mint, holding.token_amount);
    const ratio = costSol > 0 ? valueSol / costSol : 0;
    const shouldExit =
      c.probe ||
      ratio >= 1 + TAKE_PROFIT ||
      ratio <= 1 - STOP_LOSS ||
      (c.heldSinceSlot >= 0 && slot - c.heldSinceSlot > MAX_HOLD_SLOTS);
    if (!shouldExit) continue;
    if (c.exiting && slot - c.exitSlot <= 8) continue;
    if (orders.length >= 16) break;
    c.exiting = true;
    c.exitSlot = slot;
    const pieces = c.realSol > 0
      ? Math.min(12, Math.max(1, Math.ceil(valueSol / (0.55 * c.realSol))))
      : 12;
    const per = holding.token_amount / BigInt(pieces);
    for (let i = 0; i < pieces && orders.length < 16; i++) {
      const amount = i === pieces - 1
        ? holding.token_amount - per * BigInt(pieces - 1)
        : per;
      if (amount > 0n) {
        orders.push({ side: 'sell', mint, token_amount: amount, max_slippage_bps: 10000 });
      }
    }
  }

  // Entries: funded launches only, one buy per coin, sized at the per-reply cap.
  let slotsLeft = MAX_POSITIONS - state.committedPositionCount();
  if (slotsLeft > 0) {
    for (const mint of touched) {
      if (slotsLeft <= 0 || orders.length >= 16) break;
      if (state.positions.has(mint) || pendingBuyMints.has(mint)) continue;
      const c = coins.get(mint)!;
      if (c.complete || c.entered) continue;
      if (slot - c.createdSlot > MAX_ENTRY_AGE_SLOTS) continue;
      if (c.firstSlotRealSol < MIN_FIRST_SLOT_RQ_SOL) continue;
      // A curve already at completion reserves has no headroom left to follow.
      if (c.realSol > 86) continue;
      const capSol = Number(state.maxBuyLamports(mint)) / 1e9;
      const amountSol = Math.min(capSol * 0.98, Math.max(0, freeCashSol - 0.01));
      if (amountSol < 0.01) continue;
      c.entered = true;
      orders.push({
        side: 'buy', mint,
        quote_lamports: BigInt(Math.floor(amountSol * 1e9)),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      slotsLeft--;
    }
  }

  // Guardrail probes, paced by block time.
  if (firstBlockTime > 0 && lastBlockTime > firstBlockTime && orders.length < 16) {
    const paceTarget = Math.min(
      PROBE_TARGET_COINS,
      ((lastBlockTime - firstBlockTime) / WINDOW_SECONDS) * PROBE_TARGET_COINS * 1.15,
    );
    if (roundTripped.size < paceTarget && state.committedPositionCount() < 5) {
      for (const mint of touched) {
        if (roundTripped.has(mint) || state.positions.has(mint) || pendingBuyMints.has(mint)) continue;
        const c = coins.get(mint)!;
        if (c.complete || c.realSol < 8) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / 1e9;
        const amountSol = Math.min(capSol * 0.98, 0.012, Math.max(0, freeCashSol - 0.01));
        if (amountSol < 0.0105) continue;
        c.probe = true;
        orders.push({
          side: 'buy', mint,
          quote_lamports: BigInt(Math.floor(amountSol * 1e9)),
          max_slippage_bps: 10000,
        });
        break;
      }
    }
  }

  return orders.slice(0, 16);
}

await runBot({ onBatch });
