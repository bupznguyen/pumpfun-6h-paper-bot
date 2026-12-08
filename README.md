# Pump.fun 6H Paper Bot

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/bupznguyen/pumpfun-6h-paper-bot/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/bupznguyen/pumpfun-6h-paper-bot/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

A deterministic paper-trading bot for the [Pump.fun 6H Paper Bot Sprint](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8) on [make.fun](https://make.fun). It trades 10 SOL of paper money on a 6-hour replay of pump.fun bonding-curve events, ranked by net PnL after all fees. Paper money only; no real funds are traded.

## Strategy

Most new pump.fun coins pump at some point and then fade (in the dev window the median coin's 30-minute return was 0.94x while 53% of coins exceeded 1.3x their first-trade price at some point). So the edge is catching a pump already in motion and leaving quickly, not picking winners:

- **Entry:** a coin at least 240 slots old, with real SOL reserves between 1 and 100 SOL, whose last 40 slots show accelerating buy pressure: at least 4 buys from at least 4 distinct wallets, net buy SOL >= 0.4, price up >= 6% from the window start, price within 6% of the window high, and more net inflow in the second half of the window than in the first. One buy per coin (at most twice per coin over the run), 0.08 SOL stake, capped by the 1%-of-real-reserve order cap.
- **Exits (whole position, first trigger wins):** take profit +30%, stop loss -15%, trailing stop 20% from the peak once the position is up 10%, time stop after 2400 slots held unless up at least 10%.
- **Guardrails:** at most 5 open positions, at most 3 SOL of cost exposed at once, at most 16 orders per batch. A tiny 0.01 SOL probe round trip keeps the run above the 20-coin minimum bar if entries ever lag the pace.

The bot is fully deterministic (no clock, no environment, no randomness) so its two grading runs match byte for byte.

## Run

The grader runs `node /bot/main.ts` (Node 22, stdlib only, nothing to install). The replay protocol shim is vendored in `vendor/makefun-bot.ts`.
