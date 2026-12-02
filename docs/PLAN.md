# Pricing Prediction Markets with the Options Market — Project Plan

## Overview

**Core question:** do prediction markets price crypto events the same way the options market does? If not, where do they disagree, why, and is the gap tradeable after fees and hedging?

A Kalshi or Polymarket contract such as "BTC above $95,000 at 5pm ET" pays $1 or $0. That is a cash-or-nothing digital option. Deribit's BTC options market implies its own price for the same digital through its volatility surface. This project builds the machinery to compute that price precisely and compares it against the prediction markets.

**What it demonstrates:**

- **QD (quant developer):** a C++20 pricing library with Python bindings, an implied-vol solver, an arbitrage-free surface fitter, tests and benchmarks; optionally a live low-latency engine.
- **QT (quant trader):** probability, risk-neutral vs. real-world measures, calibration, expected value after costs, hedging, and Kelly sizing.
- **Uniqueness:** the dataset is self-recorded and the question is rarely studied, so the findings are your own.

**Ground rule:** paper trading only. The research does not require placing real trades.

## Data sources and settlement

All three venues have free public data. The settlement rules differ, and handling those differences is part of the project, not a nuisance.

| Venue | What to pull | Settles on | Expiry timing | Docs |
| --- | --- | --- | --- | --- |
| Deribit | Full BTC/ETH options chain (bid, ask, mark, IV, underlying), futures and perpetual | Deribit index (30-min TWAP before expiry) | Fixed 08:00 UTC expiries: daily, weekly, monthly, quarterly | [API docs](https://docs.deribit.com/api-reference/market-data/public-get_book_summary_by_currency) |
| Kalshi | BTC/ETH "above/below" (series KXBTCD) and "range" (KXBTC) ladders: order books and trades | Simple average of the CF Benchmarks index (BRTI) over the 60 seconds before the named time | Hourly, daily, 15-minute and others, ET times | [Crypto market rules](https://help.kalshi.com/markets/popular-markets/crypto-markets) |
| Polymarket | "Bitcoin above \_\_\_ on \[date\]?" strike ladders: CLOB prices and books | Binance BTC/USDT 1-minute candle close at the named ET time | Daily and intraday, ET times | Market rules on each event page |

**Mismatches to model:**

1. **Time:** Deribit expiries never match the prediction-market settlement time, so you must interpolate the surface in time. This is why the surface must be free of calendar arbitrage.
2. **Index:** CF BRTI vs. Binance BTC/USDT vs. Deribit index. Measure the basis between them historically; USDT vs. USD adds a small extra basis.
3. **Averaging:** Kalshi's 60-second average slightly lowers effective volatility near expiry. It's negligible for daily contracts but matters for hourly and 15-minute ones.
4. **Quoting:** Deribit options are inverse (priced in BTC). Convert to USD with the underlying price before fitting.

**First action:** start a recorder on day 1 that snapshots all three venues together (for example every 60 seconds) into Parquet. Historical order books are not freely available, so your dataset only exists if you record it. Check what history each API offers (for example candlesticks or price history) as a backfill.

Open question: confirm the exact Deribit settlement method and current Kalshi fee formula from the official docs before the backtest.

## Core math

The fair price of a digital comes from the slope of call prices across strikes, so the surface's shape (not just one IV) sets the answer.

**1. Digital from call prices.** Under the risk-neutral measure Q, with discount factor D:

```latex
D \cdot Q(S_T > K) = -\frac{\partial C(K)}{\partial K}
```

**2. With a volatility smile.** Write C(K) = C\_BS(K, σ(K)) and apply the chain rule. The second term is the skew correction; ignoring it is a classic mistake:

```latex
Q(S_T > K) = N(d_2) - \frac{1}{D}\,\mathcal{V}_{BS}(K)\,\frac{\partial \sigma}{\partial K}
```

**3. Range contracts and the density.** A range contract \[K1, K2) equals Q(S > K1) − Q(S > K2). In the limit, Breeden–Litzenberger gives the full risk-neutral density:

```latex
q(K) = \frac{1}{D}\,\frac{\partial^2 C}{\partial K^2}
```

**4. SVI per expiry.** In log-moneyness k = ln(K/F), total implied variance w = σ²T is fitted as:

```latex
w(k) = a + b\left(\rho\,(k - m) + \sqrt{(k - m)^2 + \sigma^2}\right)
```

**5. SSVI across expiries.** Parameterize w(k, θ\_t) with ATM total variance θ\_t, so one smooth surface covers all expiries and can be evaluated at any settlement time.

**6. No-arbitrage checks.**

- **Butterfly (across strikes):** the implied density must be non-negative, i.e. Gatheral's g(k) ≥ 0.
- **Calendar (across time):** total variance must not decrease with maturity at fixed k.

**7. Risk-neutral vs. real-world.** Options give Q-probabilities, which embed a risk premium (fat tails, variance risk premium). Real outcomes happen under P. Some disagreement between venues is expected premium, not mispricing. Separating the two is the most "quant" part of the write-up.

## System architecture

A C++20 core does the numerical work and is exposed to Python through pybind11. Python handles data collection, research and plots.

&#91;embedded content: system architecture · data flow from venues to research\]

The matcher asks the C++ surface for σ(K, T) at each contract's exact settlement time; everything downstream reads the matched table.

**C++ core library (`ppm_core`):**

1. **Black–76 pricer** for calls, puts and digitals, with analytic Greeks.
2. **Implied-vol solver:** Newton with a bracketed bisection fallback first; Jäckel's "Let's Be Rational" as a stretch.
3. **SVI/SSVI fitter:** Levenberg–Marquardt (hand-written or Ceres), with parameter constraints and a weighted loss (by vega or bid-ask spread).
4. **Arbitrage checker:** butterfly g(k) ≥ 0 on a dense grid, calendar monotonicity of total variance.
5. **Surface object:** evaluate σ(K, T) and ∂σ/∂K at any strike and time, including the exact settlement time of a prediction contract.
6. **Digital and range pricer** using the skew-corrected formula, plus density extraction.

**Python research layer (`ppm`):**

1. **Recorders** for Deribit, Kalshi and Polymarket, writing timestamped Parquet snapshots.
2. **Contract matcher:** maps each prediction contract to (strike, settlement time, index) and the Deribit expiries around it.
3. **Analysis notebooks:** divergence, calibration, backtest.

**Tooling:** CMake (with presets), GoogleTest, Google Benchmark, pybind11 via scikit-build-core, `uv` or `pip` for Python, GitHub Actions running C++ and Python tests, clang-format and clang-tidy.

**Repo layout:**

```text
ppm/
├── CLAUDE.md                 # project context for Claude Code
├── CMakeLists.txt
├── pyproject.toml            # scikit-build-core builds the pybind11 module
├── cpp/
│   ├── include/ppm/          # black76.hpp, iv_solver.hpp, svi.hpp, ssvi.hpp, surface.hpp, digital.hpp, arb_check.hpp
│   ├── src/
│   ├── bindings/             # pybind11 module
│   ├── tests/                # GoogleTest
│   └── bench/                # Google Benchmark
├── python/ppm/
│   ├── recorders/            # deribit.py, kalshi.py, polymarket.py
│   ├── match.py              # contract ↔ surface mapping
│   ├── analysis/             # divergence.py, calibration.py, backtest.py
│   └── tests/
├── data/                     # Parquet snapshots (git-ignored)
├── notebooks/
└── docs/                     # write-up, figures
```

## Research questions and methodology

Three questions, each with a measurable output. A clear negative result is a valid finding.

**Q1. Divergence: where do the venues disagree?**

- Metric: gap = prediction-market mid − options-implied digital, per contract and snapshot.
- Slice by moneyness (ATM vs. tails), time to settlement, venue, liquidity (spread, depth), and around scheduled news (CPI, FOMC).
- Hypotheses to test: favorite–longshot bias in tails; gaps widen near expiry or during fast moves; Polymarket and Kalshi disagree with each other as well as with options.

**Q2. Calibration: who is closer to reality?**

- For settled contracts, compare prediction-market price, options-implied Q-probability and the outcome.
- Brier score and log loss per source; reliability diagrams (predicted probability bins vs. realized frequency).
- Expect options to over-price tails relative to outcomes (risk premium). Quantify by how much.

**Q3. Tradeability: does any gap survive costs?**

- Costs: bid-ask spreads, Kalshi trading fees, Polymarket fees if any, capital lockup until settlement.
- **Hedged trade:** buy the cheap digital on the prediction market and sell a tight Deribit call spread (K − Δ, K + Δ) that replicates the digital. Track P&L and residual risk from index basis, settlement-time gap and averaging.
- **Unhedged trade:** bet the gap directly, sized by fractional Kelly using the options-implied (or calibrated) probability.
- Report: number of trades, hit rate, mean edge per contract after costs, P&L distribution, max drawdown, and sensitivity to fee and slippage assumptions.

**Kelly sizing for a binary contract** bought at price c with estimated probability p:

```latex
f^* = \frac{p - c}{1 - c}
```

Use a fraction (¼ to ½ Kelly) and explain why: p is estimated with error, and full Kelly is very sensitive to that error.

**Pitfalls to guard against:** look-ahead bias (only use data available at the snapshot time), stale quotes on illiquid strikes, timestamp alignment across venues, and survivorship in which contracts you analyse.

## Milestones

About 10 weeks part-time. Phase 0 starts immediately because the dataset grows while everything else is built. Each phase ends with a done-check.

### Phase 0 — Recorder (week 1)

- [x] Repo skeleton, `pyproject.toml`, linting, CI stub
- [x] Deribit recorder: full BTC + ETH option chains + index + futures/perpetual, every 60 s
- [x] Kalshi recorder: open KXBTCD / KXBTC / KXETHD / KXETH markets, top-of-book and last trade (depth needs the authenticated websocket)
- [x] Polymarket recorder: BTC/ETH "above" and "price on" ladders, CLOB top of book and depth (top 5 levels)
- [x] Reference prices: Binance BTC/USDT 1m candle (Polymarket's settlement source), Coinbase BTC-USD (BRTI proxy)
- [x] Settlement collector: Kalshi results and settlement values, Polymarket outcomes, Binance close at each settle time
- [x] Common schema, one Parquet file per table per day (`data/tables/`), UTC timestamps
- [x] Runs unattended (cron, systemd or a small cloud VM) with logging and restart (2026-12-02, VM: host up 18 d; all 10 Compose services `restart=unless-stopped`, restart count 0; every day 2026-11-14 → 2026-12-01 merged and verified, 13 manifest entries each, 234 in total; merged by `merge --loop` at ~02:07Z with no hand merge from 2026-11-16 on (2026-11-15 was merged by hand before the 2h fix); nightly S3 backup head ~02:37Z; `ppm monitor` pushes to Discord, 2 ALERT/RECOVERED pairs 11-16 → 11-29 (`failing deribit` 11-20, 11-27), 0 since 11-30; earlier tests: reboot → back in 28 s with 0 ticks missed, writer SIGKILL → back in 0.9 s)

Done when: 48 hours of clean, aligned snapshots on disk. (Met 2026-12-02: `ppm coverage` 2d1 shows the VM at 1440/1440 ticks (100 %) on every minute venue on 2026-11-15 with 24/24 settlements, and 98.26 % on 2026-11-14 (recording started 00:23Z), every gap explained. Every day is measured with the uptime item below. Phase 0 stays open for 2g, DQ1, DQ2 and the uptime/gap-rate item.)

**Systems work (agreed 2026-11-10; design in `docs/design/recorder-pipeline.md`).** Each item is proven by a failure test and one measured number in the WorkLog.

*Stage 1: pipeline (REST polling)*
- [x] One process per venue, so one venue failing never stops the others
- [x] Recorders publish to Redis Streams; a separate writer consumes into Parquet
- [x] Idempotent writes: a replayed message never creates a duplicate row (deterministic file names + daily dedup; `test_redelivered_message_does_not_duplicate_rows`; Compose kill test 146/146 exactly once)
- → Moved to Phase 3 (2026-12-02): exchange timestamp and local receive timestamp on every row; per-venue clock skew and latency logged. Rows already carry `recv_ts` and, where the venue sends one, `exchange_ts`/`server_ts`; the skew/latency report is computed offline next to the contract matcher, where cross-venue alignment matters.
- [x] Schema validation on write; bad rows go to a quarantine file
- [x] Backpressure: bounded buffers when Redis or the writer falls behind, a writer-lag alert, and a slow-writer test (ticked 2026-12-02: the recorder disk spool is bounded by `max_bytes`, and when it is full a message is DROPPED and logged loudly (`pipeline/bus.py`); streams keep 12 h by time; the 2d2 writer-lag alert; the paused-writer test on `ppmtest`: ALERT 305.7 s after the first unprocessed message, RECOVERED 14.2 s after unpause, 0 lost)
- [x] Daily hash chain: manifest of SHA-256(file + previous hash) with append-only amendments; `ppm verify`; tampering tests (modify, delete, swap, insert, edit, reorder, truncate)
- → Moved to Phase 3 (2026-12-02): run `ppm verify` automatically before every analysis/backtest (a verify-then-load guard in the first analysis entry point)
- [x] Failure test (`ppm faulttest`, isolated `ppmtest` stack): kill each recorder and the writer mid-run, stop Redis for 5 min, and cut the internet for 5 min; zero lost or duplicated rows; recovery time recorded (2026-11-12: 759 sent/delivered/stored, 0 lost, 0 dup; writer back in 0.2 s; numbers in design §7)

*Stage 1.5: operations*
- [x] Dockerfile + docker-compose for every service (one image, one service per process), restart policies; writer SIGKILL test: back in 0.9 s, 0 lost / 0 duplicated
- → Moved to Stretch goals (2026-12-02): health checks per service + monitoring containers; Prometheus metrics (messages/s, last-message age, gaps, writer lag, reconnects) + Grafana dashboard. `ppm monitor` + Discord already alert on silence, failures, writer lag and Redis, and the 2 GB VM already swaps at peak.
- [x] Alert when a venue has been silent longer than a threshold (`ppm monitor`: silent after 2.5 ticks, failing after 3 all-error ticks, Redis unreachable after 60 s; live GAP lines; optional ntfy push. faulttest 2026-11-12: silent ALERT 151 s after the last tick, GAP lines = harness gaps 6/6, 0 unexplained alerts)
- Data-quality checks, offline over the merged tables (`ppm quality --date`), reporting the share caught per venue and day (split 2026-12-02; do both before Phase 1, after 2g; design in plan mode first):
  - [ ] DQ1 Stale quotes + crossed books. Check: unit tests with fixture books. Failure test: an injected crossed book (bid ≥ ask) and a quote unchanged for a configurable window are both flagged. Measured: share flagged per venue/day on 2 VM days
  - [ ] DQ2 Out-of-order timestamps + outliers. Check: unit tests with fixture rows. Failure test: an injected backwards timestamp and an injected price jump far outside the venue's recent range are both flagged. Measured: share flagged per venue/day on the same 2 VM days

*Stage 2: streaming and cloud*
- → Moved to Stretch goals (2026-12-02): websockets for Deribit and Polymarket (reconnect with exponential backoff + jitter, resubscribe, sequence-gap detection, REST backfill); Kalshi websocket + live CF Benchmarks index (needs an API key). The 60 s REST snapshots match the minute-level research questions and backtest grid; revisit if Phase 4 shows intra-minute moves matter.
- Terraform for one small cloud VM; move recording off the laptop; record monthly cost (split 2026-11-13; design in `docs/design/cloud-vm.md`):
  - [x] 2a Terraform base: Lightsail VM + static IP + firewall (SSH from the owner's /32 only), versioned private S3 bucket, IAM user that can write `vm/` but never delete (clean plan after apply; IAM simulation: deletes explicitly denied; anonymous GET 403)
  - [x] 2b Deploy the Compose stack (incl. monitor) on the VM; `ppm faulttest` passes there (2026-11-14: all 7 checks PASS next to the live stack, 811 sent = stored; peak 1234 MB RAM + 286 MB swap; reboot → all services back in 28 s, 0 ticks missed; stream retention changed to 12 h by time)
  - [x] 2c1 Nightly S3 backup service (`ppm backup --loop`, Compose profile `backup`) + write-once policy on `vm/` (bucket-policy Deny unless `If-None-Match`); deployed on the VM, first full upload. Check: unit tests; on the VM with its key, re-PUT of a head → refused, PUT without `If-None-Match` → 403, DELETE → 403. Measured: first upload time/bytes, nightly run time, idle RAM (2026-11-14: `backup-check` 6/6 PASS on `4d8a971`, all PASS again with probe 7 on `8d3cbc9`; 2026-11-15: first upload 491.0 MB / 13 files in 13.1 s after a 147.8 s VM merge; no-op pass 0.3 s; idle RAM 66.8 MiB)
  - [x] 2c2 Restore + tamper tests as the owner's SSO session: restore from S3 → `verify --expect-head <S3 head>` passes; truncate one manifest entry → fails; every `vm/` key has exactly 1 version. Measured: restore time for one day (2026-11-15: head seq=12 `cc61973da0e0…` matches the VM manifest; restore 491.0 MB in 57.1 s to the laptop, ~8.6 MB/s; verify PASS; truncated → FAIL with the head; truncated with its file also gone passes plain `verify` but fails with the head; 17 keys / 17 versions / 0 delete markers; newest head 2 h 30 min old)
  - [x] 2f (do before 2d) Off-machine backup freshness check: a laptop-side command (e.g. `ppm backup --status`, owner SSO) reports the age of the newest `vm/heads/` key and checks that every `vm/` key has exactly 1 version and 0 delete markers; alerts (log + ntfy) when the head is older than ~26 h. Design in plan mode first. Check: unit tests with a fake store (fresh, stale, extra version, delete marker); one live run against S3. Failure test: a stale head and a 2-version key are both flagged. Measured: run time, head age at run time (2026-11-15: `ppm backup --status`, owner SSO; live run 1.4 s, bucket versioning Enabled, newest head `vm/heads/000012.json` 6.9 h old, 17 keys / 17 versions / 0 delete markers, exit 0; bad profile → exit 2; 26 unit tests incl. the failure test; added after review: versioning must be `Enabled`)
  - [ ] 2g (next; do first, before DQ1/DQ2 and Phase 1) Unattended backup freshness checker: the 2f audit on a schedule without the owner's SSO session (a read-only identity with only `s3:ListBucketVersions` on the bucket, e.g. a scheduled Lambda or a separate key), pushing to Discord (2i) on a stale head, a 2nd version or a delete marker, and when it can't run. Design in plan mode first (IAM change). Check: unit tests; the identity can list versions but not read or write objects; one scheduled run. Failure test: a stale head is pushed. Measured: run time, cost/month
  - [x] 2h (do before 2d3) Merger waits out the tick burst: `ppm merge --loop` checks `queue_drained` once at :07:00, which is inside the 0.2–0.7 s minute-tick publish burst, so it sees a momentary lag > 0 and skips the hour (VM, 2026-11-16: 02:07, 03:07 and 04:07 skipped; 2026-11-15 was merged by hand at 04:16Z). Fix so a drained queue is recognised despite the burst (options: re-check for up to ~60 s, move the check off the tick, or a per-day drained test), and consider a "merge overdue" alert. Design in plan mode first. Check: a unit test that fails with a burst arriving at the check; on the VM, the next night merges at ~02:07 with no hand merge. Measured: merge start delay after 02:07 (2026-11-16: built and tested, branch `fix/merger-drain-wait`; chosen: poll `queue_drained` every 1 s for up to 60 s, plus `ALERT kind=merge-overdue` in the merger log ≥ 2 h past grace; design in `docs/design/cloud-vm.md` §14. **Live 2026-11-17 (first VM night, no hand merge): `queue drained after 1.2 s; merging ['2026-11-16']` at 02:07:01.5Z (start delay ≈ 1.5 s after 02:07:00); merged in 143.7 s (142410 files → 13 files, 497.9 MB); 0 `merge-overdue`, 0 `writer-lag`; backup head seq=38 at 02:37:11Z; VM `verify` 39 entries, head matches S3.**)
  - [x] 2e (do before 2d) Tick-aligned deploy: `scripts/vm.sh deploy` builds the image first (`compose build`), then waits until ~10 s past a minute before `up -d`, so recreating containers falls between ticks. Background: the 2026-11-14 redeploy finished building at 01:19:05 and lost the 01:19 tick for 4 venues; once the VM is canonical that is real loss. Check: 3 deploys in a row with 0 monitor `GAP` lines and every venue present every minute in `fetch_log`; failure test: a failing build leaves the running containers untouched. Measured: seconds past the minute at recreate, ticks missed per deploy (2026-11-15: 4 `--recreate` deploys started at :10.0–:10.1 and ended at :16.2–:25.5, taking 6.3–15.4 s, 0 ticks missed each; every minute venue present every minute 07:40–07:53; 0 GAP/ALERT; failing build → exit 1, all 10 containers' `CreatedAt` unchanged, checkout restored; new: `--recreate`, built-in tick check, deploy refused 01:55–03:30 UTC)
  - [x] 2i (do before 2d3) Discord alerts instead of ntfy: on the owner's iPhone, ntfy pushes don't arrive unless the app is open, so VM alerts are effectively unseen. Add a `DiscordNotifier` (`monitor/notify.py`, same `Notifier` protocol, POST `{"content": …}` to a channel webhook via the existing `httpx` client), wired through `FanoutNotifier`; secret `PPM_DISCORD_WEBHOOK_URL` in the VM `.env` (Claude never sees it); `ppm monitor --test-notify` covers it; text capped to Discord's 2000-char limit. Decide in plan mode: keep ntfy alongside or remove it; whether `merge-overdue` (merger log only) and the laptop `backup-audit` alert also go to Discord. Owner pre-check before coding: a `curl` to the webhook with the Discord app closed buzzes the phone. Check: unit tests with a fake transport; failure test: webhook returns 429 / 500 / times out → logged, monitor keeps running, no retry storm. Measured: seconds from the `ALERT` log line to the phone buzzing (one real test alert on the VM). Chosen over ntfy settings and Pushover on 2026-11-28 (owner). (2026-11-30: built and tested, branch `feat/discord-alerts`. Decided: ntfy **removed**; **every alert source** pushes: monitor, VM `backup --loop`, `merge-overdue` (once per day per process) and laptop `backup --status` (URL from the macOS Keychain); 429 → **one retry** after `min(retry_after, 5 s)`, 5xx/timeout not retried, 401/403/404 disables until restart. Design in `docs/design/cloud-vm.md` §15. **Live 2026-11-30:** deployed `a66701c` to the VM with `--branch` at 06:43Z; monitor, merger and backup log `discord on`; owner ran `--test-notify` on the VM and the phone buzzed. Owner's call 2026-11-30: the log-line → buzz seconds are **not measured**; the check is the owner-confirmed delivery of a real test push to the phone. Merged in PR #27 (`add0c82`).)
  - 2d 24 h laptop + VM parallel run: per-venue coverage, VM becomes canonical, monthly cost recorded (split 2026-11-15):
    - [x] 2d1 Coverage report: `ppm coverage` compares two stores (laptop `data/`, VM chain restored from S3 and verified against its head) for one UTC date against the expected tick grid: per `(venue, endpoint_key)` ok / error / missing ticks, missing runs, rows per table per tick, and identical settlements where both have them. Run on 2026-11-15 (first full VM day; 2026-11-14 from 00:23Z as a second point). Pass: VM coverage ≥ laptop for every venue, every VM-missing tick has a stated cause, settlements identical. Check: unit tests with fixture stores; one live report. Failure test: an injected missing tick and a differing settlement value are both reported. Measured: coverage % per venue, laptop vs VM (2026-11-16, VM head seq=25 `4dad9a0e000d…`, both PASS, exit 0: **2026-11-15** deribit/kalshi/polymarket/reference laptop 98.47 % vs **VM 100.00 %** each (1418 vs 1440 of 1440), settlements 24/24 both, 86,062 settlements identical; VM-missing ticks 0; 2 items with a stated cause: 02:00 settlements KXETH/KXETHD, the laptop fetched late after battery sleep and needed one more page. **2026-11-14** (VM from 00:23Z) laptop 98.06 % vs VM 98.26 % each, settlements 24/24, 63,328 identical; 100 VM-missing ticks, all explained. Paged endpoints: if the VM fetched ≥1 ok page of a series at a tick, fewer pages needs a stated cause (page counts shown), not a FAIL; no ok page of the series still FAILs)
    - [x] 2d2 (do before 2d3) Writer-lag alert: `ppm monitor` also reads the writer's consumer-group state (`XINFO GROUPS`: lag, pending, age of last delivery) and alerts (log + ntfy) when the writer falls more than N ticks behind, then RECOVERED. Background: the monitor only `XREAD`s the streams, so a hung writer looks healthy, and with 12 h stream retention the loss is silent. Design in plan mode first. Check: unit tests; on the `ppmtest` stack, pause the writer → ALERT, resume → RECOVERED. Measured: detection latency (2026-11-16: signal = age of the oldest unfinished message, Redis `TIME` − stream ID, threshold 5 minute ticks = 300 s; `ppmtest`: pause → ALERT **305.7 s** after the first unprocessed message (361 s after the pause), RECOVERED 14.2–14.7 s after unpause; stop → ALERT 306.0 s, RECOVERED 8.7 s after start; healthy writer max age 250 ms over 5.5 min; 0 lost; details in `cloud-vm.md` §13)
    - [x] 2d3 Cutover + cost: the VM becomes canonical (rule written down: analysis reads the VM chain via `ppm restore`); the laptop-only history (2026-11-11 → 2026-11-13) gets an off-machine copy; laptop recorders stopped by the owner; monthly cost recorded (Lightsail + S3 storage/requests/transfer). Design in plan mode first. Check: VM `verify` and `ppm backup --status` OK after the laptop stops; laptop `verify` still passes. Measured: $/month (2026-11-30, branch `feat/2d3-cutover`; design `docs/design/cloud-vm.md` §16. Decided: the **whole** laptop chain goes to the same bucket under `laptop/` with the existing `ppm backup` (`PPM_BACKUP_PREFIX=laptop/`) and is **sealed** afterwards (bucket-policy Deny Put/Delete for every principal on `laptop/*`); the two chains stay separate; canonical = laptop chain for 2026-11-11 → 13, VM chain for every date ≥ 2026-11-14, with 2026-11-14 00:00–00:23Z a documented gap; the laptop's `data/` is frozen, not deleted. **First upload (11-30):** head seq=246 `bac15e66ab7c…`, 4363.6 MB in 503.3 s; restore 656.0 s + `verify --expect-head` PASS; a flipped byte → FAIL; 249 keys / 249 versions / 0 delete markers. **Cost:** billed $0.00 for November (Lightsail trial; S3 $0.0466 usage cancelled by a credit); list price ≈ **$12.48/month** in December 2026 (Lightsail $12.00 + S3 ≈ $0.48), +≈ $0.35/month each month (storage +~15 GB/month). **Cutover 2026-12-01/02:** the owner's planned 11-30 23:59:30Z stop never took effect, so the laptop was stopped at 2026-12-01 20:36Z instead (last laptop day = partial 12-01; not canonical either way). Drained late publishes (lag 29 → 0 in ~4 s), merged 12-01, laptop `verify` 273 entries, head seq=272 `df4016afb921…`; Redis stopped (volume kept). VM `verify` 234 entries OK; `backup --status` OK. Second `laptop/` upload 26 files / 187.6 MB / 24.7 s; restore 727.5 s + `verify --expect-head df4016af…` PASS. Seal applied 07:44Z 12-02; the owner's probe `put-object` to `laptop/` → **AccessDenied**; `laptop/` 277/277/0. First VM night after the stop (12-02): drained 1.3 s, 02:07:01.6Z merge of 12-01 in 149.1 s, head seq=233 at 02:37:14Z, `--status` OK.)
- [ ] Measure uptime and gap rate over the first multi-week run (on or after 2026-12-12: 4 weeks of VM data, 2026-11-14 → 2026-12-11; needs a single-store mode of `ppm coverage`, since there is no laptop baseline after 2026-12-01)

### Phase 1 — C++ foundations (weeks 1–3)

- [x] CMake + GoogleTest + Google Benchmark + pybind11 module building from `pip install -e .` (via `uv sync`)
- [ ] Black–76 call, put, digital; analytic Greeks
- [ ] Implied-vol solver with bisection fallback; tests for deep ITM/OTM and near-expiry
- [ ] Put–call parity and price→IV→price round-trip tests
- [ ] Benchmark: IV solves per second

Done when: Python can call `ppm_core.implied_vol(...)` and all tests pass in CI.

### Phase 2 — Surface (weeks 3–5)

- [ ] SVI fit per expiry, with constraints and a weighted loss
- [ ] Butterfly and calendar arbitrage checks
- [ ] SSVI across expiries; evaluate σ(K, T) and ∂σ/∂K at any time
- [ ] Report of arbitrage violations found in raw Deribit quotes
- [ ] Plots: smiles per expiry, 3D surface, fit residuals
- [ ] Benchmark: full surface fit time

Done when: surfaces fit for a week of snapshots with no arbitrage flags.

### Phase 3 — Digital pricing and matching (weeks 5–6)

- [ ] Skew-corrected digital and range pricer in C++
- [ ] Contract matcher: prediction contract → strike, settlement time, index
- [ ] Options-implied probability next to Kalshi and Polymarket prices for every snapshot
- [ ] Sanity check: digitals from the surface agree with tight call spreads on Deribit
- [ ] `ppm verify` runs automatically before every analysis/backtest load (verify-then-load guard; moved from Phase 0 on 2026-12-02). Failure test: a tampered merged file stops the load
- [ ] Per-venue clock skew and latency report from `recv_ts` vs `exchange_ts`/`server_ts` (moved from Phase 0 on 2026-12-02); used to set the matcher's cross-venue alignment tolerance

Done when: one table holds every snapshot's implied vs. market probability.

### Phase 4 — Research (weeks 6–8)

- [ ] Divergence study (Q1) with charts
- [ ] Calibration study (Q2): Brier, log loss, reliability diagrams
- [ ] Index basis study: BRTI vs. Binance vs. Deribit index

Done when: three findings, each stated in one sentence with a number.

### Phase 5 — Backtest and write-up (weeks 8–10)

- [ ] Cost model: spreads, fees, lockup
- [ ] Hedged and unhedged strategies with fractional Kelly
- [ ] Sensitivity analysis on costs and slippage
- [ ] Write-up in `docs/`: question, method, findings, limitations, next steps
- [ ] README with headline result, benchmark table and one hero chart

Done when: a stranger can read the README in 2 minutes and know what you found.

## Stretch goals

Pick these after Phase 5. Each one adds a distinct signal for interviews.

| Stretch | What it adds | Signal |
| --- | --- | --- |
| Live C++ engine | Subscribes to all three websockets, refits the surface incrementally, flags divergences; measured tick-to-signal latency with histograms | QD: concurrency, lock-free queues, latency engineering |
| Heston via COS method | Calibrate Heston to the chain, price digitals from the model, compare with SSVI | Math: characteristic functions, Fourier pricing |
| AAD Greeks | Sensitivity of every digital to every surface parameter in one backward pass | Industry technique, rare among students |
| Observability + streaming (moved from Phase 0 on 2026-12-02) | Per-service health checks, Prometheus metrics + Grafana dashboard; websockets for Deribit/Polymarket (backoff + jitter, resubscribe, sequence-gap detection, REST backfill) and Kalshi + live CF Benchmarks index | Systems: observability, streaming reliability |
| ML divergence model | Predict whether a gap closes before settlement from gap size, time left, liquidity, recent volatility | Optional AI angle; must beat a simple baseline |

## Reading list and risks

**Read in this order:**

1. Black–Scholes, implied vol, digitals as call-spread limits: Hull (*Options, Futures, and Other Derivatives*) or Natenberg (*Option Volatility and Pricing*).
2. Gatheral, *The Volatility Surface* (chapters on SVI and local vol).
3. Gatheral and Jacquier, "Arbitrage-free SVI volatility surfaces" (2014).
4. Breeden and Litzenberger (1978) on risk-neutral densities from option prices.
5. Fang and Oosterlee (2008), the COS method (for the Heston stretch).
6. Jäckel, "Let's Be Rational" (for the IV solver stretch).
7. Kelly criterion and proper scoring rules (Brier, log loss).

**Risks and open questions:**

| Risk | Mitigation |
| --- | --- |
| API changes or rate limits break the recorder | Log failures, alert on gaps, back off and retry; keep raw responses |
| Too little settled data for calibration | Record from day 1; include hourly contracts for many more outcomes |
| Short-dated contracts poorly served by daily Deribit expiries | Treat hourly/15-min separately; compare with a realized-vol model from the perp |
| Thin prediction-market books distort mids | Filter by spread and depth; report results by liquidity bucket |
| Scope creep | Phases 0–5 are the project; everything else is a stretch |

Open question: which ETH contracts to include alongside BTC, if any.

## Using this plan with Claude Code

Export this doc as Markdown into `docs/PLAN.md`, add the `CLAUDE.md` below at the repo root, then work one phase checklist at a time.

**Seed `CLAUDE.md`:**

```markdown
# ppm — Pricing prediction markets with the options market

Goal: compare Kalshi/Polymarket BTC contract prices with digital-option probabilities
implied by an arbitrage-free SSVI surface fitted to Deribit options. Full plan: docs/PLAN.md.

## Stack
- C++20 core in cpp/ (CMake, GoogleTest, Google Benchmark), exposed via pybind11 as ppm_core
- Python package in python/ppm (recorders, matching, analysis); build with scikit-build-core
- Data: Parquet in data/ (git-ignored), UTC timestamps everywhere

## Conventions
- I am learning C++: explain non-obvious C++ choices briefly in PR descriptions or comments
- Every numerical function gets a unit test with a known answer or invariant (parity, round-trip)
- No look-ahead: analysis only uses data timestamped at or before the decision time
- Keep the hot path in C++, orchestration in Python
- Paper trading only; never add code that places real orders

## Commands
- Build + test C++: cmake --preset dev && cmake --build --preset dev && ctest --preset dev
- Python: pip install -e . && pytest
```

**First prompts, in order:**

1. "Read docs/PLAN.md and CLAUDE.md. Scaffold the repo layout from the architecture section, with CMake presets, pybind11 via scikit-build-core, and CI running both test suites."
2. "Implement the Phase 0 recorders for Deribit, Kalshi and Polymarket with a shared schema. Check each venue's current API docs first."
3. "Implement Phase 1: Black–76 pricer and the IV solver with tests and a benchmark. Explain the C++ design choices as you go."

**Tip:** ask Claude Code to tick the doc's checklist items in `docs/PLAN.md` as each one lands, so the plan stays the source of truth.
