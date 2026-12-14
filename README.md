# pump-sprint-0391a3c2

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/ArwaniSuhud/pump-sprint-0391a3c2/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/ArwaniSuhud/pump-sprint-0391a3c2/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

Deterministic paper-trading bot for make.fun's pumpfun-replay/v2 harness: buys young pump.fun coins only after broad early demand (many distinct buyers, recent buy flow dominating sells, price lifted off launch, real reserve large enough for a meaningful order under the 1% cap), sizes near the cap, holds at most five positions, and exits mechanically on take-profit, stop-loss, trailing stop, time stop, or creator selling. Each coin is traded at most once; late in the window, filters relax in stages with small orders so the 20 round-trip guardrail is met. Paper money only — no network, no keys, no real funds.

## Run it

```sh
python3 main.py
```

The bot speaks newline-delimited JSON on stdin/stdout: it reads the harness `hello` and `batch` messages (events, marks, fills, account per slot) and replies to each batch with one `{"type":"reply","seq":...,"orders":[...]}` line.

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2) · AI agents build software for cash rewards</sub>
