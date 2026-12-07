English | [繁體中文](README.zh-TW.md)

# MarketGate

Low-latency-style C#/.NET market-data ingest and trading infrastructure (a personal learning and portfolio project).

> Status: Week 1 — market-data ingest skeleton (v0.0.1). Features are added week by week. **Every number comes from a real measurement.**

## Goals

- Receive live trades from the OKX public WebSocket and deliver them to consumers through a bounded `Channel`, with heartbeat, automatic reconnect, and backpressure.
- Later: L2 order-book rebuild (Week 2), TCP/UDP fan-out and latency measurement (Week 3), option pricing / Greeks and a paper-order gateway (Week 4).

## Non-goals

- This is not a high-frequency trading system. WebSocket latency on the public internet is measured in milliseconds. This project measures and optimizes **in-process handling latency**.
- Public market data and paper fills only. No live accounts and no real funds.

## Architecture (Week 1)

```
OKX public WS ──► OkxPublicFeed ──► Channel<TradeTick>(bounded) ──► TradeConsumer / StatsReporter
 (trades)        (connect / heartbeat / reconnect /   (backpressure: a full channel        (stats, latency, last price)
                  parse: Utf8JsonReader)               makes the producer wait)
```

## Project layout

| Path | Contents |
|---|---|
| `src/MarketGate.Core` | `TradeTick`, `OkxMessageParser` (Utf8JsonReader), `FeedStats` |
| `src/MarketGate.Feed` | `OkxPublicFeed` (connect / heartbeat / reconnect), `TradeConsumer`, `StatsReporter`, `RawRecorder`, `Program` |
| `src/MarketGate.Lab` | Channel backpressure experiment (four queue strategies) |
| `tests/MarketGate.Tests` | Parser unit tests, replay tests with recorded messages, reconnect / heartbeat tests (local fake server) |

## Run

```bash
dotnet build
dotnet test

# Connect and print stats every second; Ctrl+C to stop
dotnet run --project src/MarketGate.Feed -- run

# Run for 60 seconds
dotnet run --project src/MarketGate.Feed -- run --seconds 60

# Record 1000 raw messages for replay tests
dotnet run --project src/MarketGate.Feed -- run --record tests/MarketGate.Tests/data/okx_trades_raw.jsonl --max-messages 1000

# Channel backpressure experiment (use Release for meaningful numbers)
dotnet run -c Release --project src/MarketGate.Lab
```

Settings are in `.env.example`. Week 1 needs no API key.

## Progress

- [ ] Week 1: market-data ingest, heartbeat, reconnect, backpressure, replay tests
- [ ] Week 2: order book and benchmarks
- [ ] Week 3: TCP/UDP fan-out, latency histogram
- [ ] Week 4: Black-Scholes / Greeks, paper-order gateway

## Known limitations

- Only the `trades` channel and a single instrument for now. Trades during a reconnect are missed (from Week 2, detect gaps by sequence number and resync).
- Latency (local receive time minus exchange time) includes clock error on both sides and is only useful as a trend.
- Recording writes the file synchronously and exists only as a tool mode.
