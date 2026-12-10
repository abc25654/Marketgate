namespace MarketGate.Core;

/// <summary>
/// 成交方向（taker 的方向）。
/// 為什麼用 enum 而不是 string "buy"/"sell"：
///   - 每筆 tick 如果都 new 一個 string，在行情高峰（每秒數千筆）會製造大量垃圾，觸發 GC 暫停。
///   - enum 只占 1 byte，比較是整數比較，策略端（例如「主動買盤佔比」）會大量用到。
/// </summary>
public enum Side : byte
{
    Unknown = 0,
    Buy = 1,
    Sell = 2,
}

/// <summary>
/// 標準化後的一筆成交。整個系統內部只流通這個型別，不流通交易所的原始 JSON。
///
/// 為什麼要「標準化」：
///   現實中你之後會接 OKX、Binance、Bitfinex……每家欄位名稱、時間單位、字串/數字格式都不同。
///   如果策略、訂單簿、風控直接吃交易所 JSON，每新增一家交易所就要改一遍全系統。
///   標準化層 (parser/adapter) 把差異擋在系統邊界，內部永遠只有 TradeTick。
///
/// 為什麼用 readonly record struct：
///   - struct：放進 Channel 時是「值複製」，不會每筆成交都在 heap 上配置一個物件 → GC 壓力小。
///   - readonly：成交是歷史事實，不可變；多執行緒傳遞時不用擔心被別人改掉。
///   - record：免費得到 Equals / ToString，單元測試比對很方便。
///
/// 為什麼價格與數量用 decimal 而不是 double：
///   double 是二進位浮點，0.1 + 0.2 != 0.3；價格 42219.9 在 double 裡是近似值。
///   用於「顯示、對帳、算 PnL」時，累積誤差會讓你的帳對不上交易所。
///   decimal 是十進位，精確表示交易所給的字串。代價是比 double 慢（算 Greeks 時我們會轉 double，
///   這是 Week 4 的主題）。
/// </summary>
/// <param name="InstId">商品代號，例如 BTC-USDT。</param>
/// <param name="TradeId">交易所給的成交編號，用來去重與檢查是否漏單。</param>
/// <param name="Price">成交價。</param>
/// <param name="Size">成交量（基礎幣數量）。</param>
/// <param name="Side">taker 方向。</param>
/// <param name="ExchangeTsMs">交易所撮合時間（Unix 毫秒）。</param>
/// <param name="RecvTsMs">本機收到時間（Unix 毫秒）。兩者相減 ≈ 傳輸延遲（含時鐘誤差）。</param>
public readonly record struct TradeTick(
    string InstId,
    long TradeId,
    decimal Price,
    decimal Size,
    Side Side,
    long ExchangeTsMs,
    long RecvTsMs);
