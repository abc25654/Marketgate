# MarketGate

低延遲風格的 C#/.NET 行情接入與交易基礎設施（個人學習／作品集專案）。

> 狀態：Week 1 — 行情接入骨架（v0.0.1）。以下功能分週加入，**每項數字都以實測為準**。

## 目標

- 從 OKX 公開 WebSocket 接收即時成交，經「有界 Channel」送到消費者，具備心跳、自動重連、背壓。
- 之後加入：L2 訂單簿重建（Week 2）、TCP/UDP 扇出與延遲量測（Week 3）、期權定價／Greeks 與紙上下單閘道（Week 4）。

## 非目標（誠實聲明）

- 這**不是**高頻交易系統。公開網際網路上的 WebSocket 延遲是毫秒級；本專案量測並優化的是**本機內部處理延遲**。
- 只使用公開行情與紙上成交；不連接任何實盤帳戶，不處理資金。

## 架構（Week 1）

```
OKX public WS ──► OkxPublicFeed ──► Channel<TradeTick>(bounded) ──► TradeConsumer / StatsReporter
 (trades)        (連線/心跳/重連/       (背壓：滿了就讓生產者等)        (統計、延遲、最後價)
                  解析：Utf8JsonReader)
```

## 專案結構

| 路徑 | 內容 |
|---|---|
| `src/MarketGate.Core` | `TradeTick`、`OkxMessageParser`（Utf8JsonReader）、`FeedStats` |
| `src/MarketGate.Feed` | `OkxPublicFeed`（連線／心跳／重連）、`TradeConsumer`、`StatsReporter`、`RawRecorder`、`Program` |
| `src/MarketGate.Lab` | Channel 背壓實驗（四種佇列策略比較） |
| `tests/MarketGate.Tests` | 解析器單元測試、真實訊息重播測試、重連／心跳測試（本機假伺服器） |

## 執行

```bash
dotnet build
dotnet test

# 連線並每秒印統計；Ctrl+C 結束
dotnet run --project src/MarketGate.Feed -- run

# 只跑 60 秒
dotnet run --project src/MarketGate.Feed -- run --seconds 60

# 錄製 1000 則原始訊息供重播測試使用
dotnet run --project src/MarketGate.Feed -- run --record tests/MarketGate.Tests/data/okx_trades_raw.jsonl --max-messages 1000

# Channel 背壓實驗（用 Release 才準）
dotnet run -c Release --project src/MarketGate.Lab
```

設定見 `.env.example`（Week 1 不需要任何 API key）。

## 進度

- [# MarketGate

低延遲風格的 C#/.NET 行情接入與交易基礎設施（個人學習／作品集專案）。

> 狀態：Week 1 — 行情接入骨架（v0.0.1）。以下功能分週加入，**每項數字都以實測為準**。

## 目標

- 從 OKX 公開 WebSocket 接收即時成交，經「有界 Channel」送到消費者，具備心跳、自動重連、背壓。
- 之後加入：L2 訂單簿重建（Week 2）、TCP/UDP 扇出與延遲量測（Week 3）、期權定價／Greeks 與紙上下單閘道（Week 4）。

## 非目標（誠實聲明）

- 這**不是**高頻交易系統。公開網際網路上的 WebSocket 延遲是毫秒級；本專案量測並優化的是**本機內部處理延遲**。
- 只使用公開行情與紙上成交；不連接任何實盤帳戶，不處理資金。

## 架構（Week 1）

```
OKX public WS ──► OkxPublicFeed ──► Channel<TradeTick>(bounded) ──► TradeConsumer / StatsReporter
 (trades)        (連線/心跳/重連/       (背壓：滿了就讓生產者等)        (統計、延遲、最後價)
                  解析：Utf8JsonReader)
```

## 專案結構

| 路徑 | 內容 |
|---|---|
| `src/MarketGate.Core` | `TradeTick`、`OkxMessageParser`（Utf8JsonReader）、`FeedStats` |
| `src/MarketGate.Feed` | `OkxPublicFeed`（連線／心跳／重連）、`TradeConsumer`、`StatsReporter`、`RawRecorder`、`Program` |
| `src/MarketGate.Lab` | Channel 背壓實驗（四種佇列策略比較） |
| `tests/MarketGate.Tests` | 解析器單元測試、真實訊息重播測試、重連／心跳測試（本機假伺服器） |

## 執行

```bash
dotnet build
dotnet test

# 連線並每秒印統計；Ctrl+C 結束
dotnet run --project src/MarketGate.Feed -- run

# 只跑 60 秒
dotnet run --project src/MarketGate.Feed -- run --seconds 60

# 錄製 1000 則原始訊息供重播測試使用
dotnet run --project src/MarketGate.Feed -- run --record tests/MarketGate.Tests/data/okx_trades_raw.jsonl --max-messages 1000

# Channel 背壓實驗（用 Release 才準）
dotnet run -c Release --project src/MarketGate.Lab
```

設定見 `.env.example`（Week 1 不需要任何 API key）。

## 進度

- [ ] Week 1：行情接入、心跳、重連、背壓、重播測試
- [ ] Week 2：訂單簿與基準測試
- [ ] Week 3：TCP/UDP 扇出、延遲直方圖
- [ ] Week 4：Black-Scholes／Greeks、紙上下單閘道

## 已知限制

- 目前只接 `trades` 頻道、單一商品；重連期間的成交會漏掉（Week 2 起以序號偵測缺口並重新同步）。
- 延遲數字（本機收到時間 − 交易所時間）包含兩邊時鐘誤差，只適合看趨勢。
- 錄製是同步寫檔，僅作為工具模式。
] Week 1：行情接入、心跳、重連、背壓、重播測試
- [ ] Week 2：訂單簿與基準測試
- [ ] Week 3：TCP/UDP 扇出、延遲直方圖
- [ ] Week 4：Black-Scholes／Greeks、紙上下單閘道

## 已知限制

- 目前只接 `trades` 頻道、單一商品；重連期間的成交會漏掉（Week 2 起以序號偵測缺口並重新同步）。
- 延遲數字（本機收到時間 − 交易所時間）包含兩邊時鐘誤差，只適合看趨勢。
- 錄製是同步寫檔，僅作為工具模式。
