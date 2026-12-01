// trading-bot/src/exec/addOn.js
//
// IN-GAME ADD-ON (policy.addOn; Carm-3, user 2026-11-30). After tip, the first
// time the held team's price falls dropCents below what the bot paid for it,
// within maxMinutesAfterTip, buy MORE of the same team at the ask: sizeMultiple x
// the original stake, held to the final. One add-on per game.
//
// Why: the pre-game mispricing the model finds is carried into in-game prices
// (they are built off the pre-game line), so a dip on the model's team is the same
// edge at a cheaper price. Replay on Bain-3's picks (Polymarket minute prices,
// 2024-25 + 2025-26): adding on a 10c drop by halftime returned +18% per add-on
// vs -6.7% for the same rule on every team. Season simulation: 7.5% pre-game +
// 0.5x add-on beat 15% with no add-on in every haircut scenario. Script:
// scratchpad bain_ingame.js, addon_sim.js.
//
// The book is the latest recorded one, at most 11 min old (the recorder writes on a change or a 10-min
// heartbeat). Paper fills walk the recorded ask ladder like every other entry, and the taker
// fee (feeRate x p x (1 - p) per share) is ADDED to the cost, so the record is
// after fees. No exit order: the add-on rides to the final with the position.
// Add-on trades are tagged fill_detail.addOn = true and do not count against the
// pre-game open-exposure cap (run/tick-nba.js).

const { cfg } = require("../config");
const { q } = require("../db");
const log = require("../log");
const { walkDepth, recordFill } = require("./paper");

async function runAddOns(botId, now, { dry = false, nav = 0 } = {}) {
  const a = cfg().policy.addOn;
  if (!a || !a.enabled) return 0;
  const drop = Number(a.dropCents), k = Number(a.sizeMultiple), maxMin = Number(a.maxMinutesAfterTip);
  const feeRate = Number(a.takerFeeRate ?? 0.05);
  if (!(drop > 0) || !(k > 0) || !(maxMin > 0)) return 0;

  // Games in progress (inside the window) where the bot holds a side and has not added yet.
  const { rows } = await q(
    `select p.game_id, p.token_id, p.side, g.kickoff, g.home_team, g.away_team,
            t.id first_trade_id, t.fill_price::float8 entry_price, t.notional_usd::float8 stake,
            t.p_fair::float8 p_fair, t.feature_id, t.condition_id
       from bots.positions p
       join sports.nba_games g on g.game_id = p.game_id
       join lateral (select * from bots.trades x
                      where x.bot_id = p.bot_id and x.token_id = p.token_id and x.action = 'BUY'
                      order by x.opened_at asc limit 1) t on true
      where p.bot_id = $1 and p.shares > 0
        and g.kickoff <= $2 and g.kickoff > $2::timestamptz - ($3 || ' minutes')::interval
        and not exists (select 1 from bots.trades y where y.bot_id = p.bot_id and y.token_id = p.token_id
                           and y.fill_detail->>'addOn' = 'true')`,
    [botId, now.toISOString(), String(maxMin)]);

  let added = 0;
  for (const r of rows) {
    const label = `${r.away_team} @ ${r.home_team}`;
    const { rows: bk } = await q(
      `select * from sports.odds_history where token_id = $1 and ts > $2::timestamptz - interval '11 minutes'
        order by ts desc limit 1`, [r.token_id, now.toISOString()]);
    const book = bk[0];
    if (!book || book.mid == null || book.best_ask == null) continue;
    const mid = Number(book.mid), ask = Number(book.best_ask);
    const trigger = r.entry_price - 0.005 - drop;   // the entry was paid at the ask: ~0.5c above the mid
    if (mid > trigger + 1e-9) continue;
    if (ask < Number(a.minPrice ?? 0.05) || ask > Number(a.maxPrice ?? 0.95)) continue;

    const usd = k * r.stake;
    const shares = Math.floor((usd / ask) * 100) / 100;
    const fill = walkDepth(book.asks, shares, cfg().policy.maxSlippageCents, ask);
    if (!fill.filledShares) { log(`  ADD   ${label.padEnd(10)} triggered but no fillable depth`); continue; }
    const fee = fill.consumed.reduce((s, [p, n]) => s + feeRate * p * (1 - p) * n, 0);
    const minsIn = (now.getTime() - new Date(r.kickoff).getTime()) / 60000;
    log(`  ADD   ${label.padEnd(10)} ${r.side.toUpperCase()} mid ${mid.toFixed(3)} <= ${trigger.toFixed(3)} ` +
        `(paid ${r.entry_price.toFixed(3)}) ${minsIn.toFixed(0)} min in: ${fill.filledShares} sh @ ${fill.avgPrice.toFixed(3)} ` +
        `$${fill.costUsd.toFixed(2)} + fee $${fee.toFixed(2)}${dry ? " (dry)" : ""}`);
    if (dry) continue;

    const homeMid = r.side === "home" ? mid : 1 - mid;
    const fairSide = r.side === "home" ? r.p_fair : 1 - r.p_fair;
    const decision = { side: r.side, price: ask, shares, edge: fairSide - ask, conviction: null, kellyFraction: null };
    await recordFill({
      botId, game: { game_id: r.game_id, kickoff: r.kickoff }, decision,
      forecast: { p_market: homeMid, p_fair: r.p_fair },
      book: { ...book, condition_id: book.condition_id || r.condition_id },
      featureId: r.feature_id, nav,
      fill: { ...fill, costUsd: fill.costUsd + fee },
      detail: { addOn: true, consumed: fill.consumed, bookTs: book.ts, feeUsd: +fee.toFixed(4),
                triggerMid: +trigger.toFixed(4), mid, minutesAfterTip: +minsIn.toFixed(1),
                firstTradeId: r.first_trade_id },
    });
    added++;
  }
  return added;
}

module.exports = { runAddOns };
