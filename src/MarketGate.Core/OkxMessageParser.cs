using System.Buffers.Text;
using System.Text.Json;

namespace MarketGate.Core;

/// <summary>解析結果的種類。呼叫端依種類決定要做什麼（寫進 Channel、記 log、還是重連）。</summary>
public enum OkxMessageKind
{
    /// <summary>不是合法 JSON，或缺少必要欄位。整則訊息作廢（output 不會被汙染）。</summary>
    Invalid,
    /// <summary>成交推播，ticks 已加入 output。</summary>
    Trades,
    /// <summary>訂閱成功的回覆 (event = subscribe)。</summary>
    Subscribed,
    /// <summary>交易所回報錯誤 (event = error)，info 內有 code 與 msg。</summary>
    Error,
    /// <summary>其他我們目前不關心的訊息 (例如 unsubscribe、notice)。</summary>
    Other,
}

/// <summary>
/// 把 OKX v5 public WebSocket 的 trades 推播，從 UTF-8 bytes 直接解析成 <see cref="TradeTick"/>。
///
/// ───────────── 為什麼不用 JsonSerializer.Deserialize<T>()？ ─────────────
/// 現實問題：
///   行情高峰（例如 CPI 公布、爆倉瀑布）時，BTC-USDT 每秒可能有數千則推播。
///   JsonSerializer 路線：bytes → string (配置) → 物件圖 (每則訊息配置 DTO、List、多個 string) → 再轉成 TradeTick。
///   每則訊息配置數 KB，每秒數 MB 垃圾 → Gen0 GC 頻繁 → 偶發 GC 暫停 (毫秒級)。
///   對交易系統而言，「平均延遲」不是重點，「尾延遲 p99/p99.9」才是：一次 GC 暫停，就是你在最糟的時間點看到過期價格。
///
/// Utf8JsonReader 路線：
///   - 直接讀 byte span，不先轉 string，不建中間物件。
///   - 只在我們「需要」的欄位上取值，不認識的欄位直接 Skip。
///   - 唯一的配置是 instId 字串，而我們還做了快取（見 ReadInstId），所以穩態下幾乎零配置。
/// 代價：程式碼比 JsonSerializer 長、要自己處理欄位缺漏。這就是「用工程複雜度換尾延遲」，
///   也是面試官會問「你為什麼這樣做」的地方（Week 2 會用 BenchmarkDotNet 量出差距）。
///
/// ───────────── 為什麼是「類別」而不是 static ─────────────
///   因為內含 _lastInstId 快取。它不是 thread-safe：一個 parser 只給一條接收迴圈使用（單執行緒），
///   這在現實中很合理——一條連線一個接收 loop，每個 loop 自己一個 parser，不需要鎖。
/// </summary>
public sealed class OkxMessageParser
{
    private string? _lastInstId;

    /// <summary>OKX 的心跳回應是純文字 "pong"，不是 JSON。必須在丟給 JSON 解析之前先判斷，否則會被當成壞訊息。</summary>
    public static bool IsPong(ReadOnlySpan<byte> utf8) => utf8.SequenceEqual("pong"u8);

    /// <summary>
    /// 解析一則完整的 WebSocket 文字訊息。
    /// </summary>
    /// <param name="utf8">訊息 bytes（呼叫端負責把分片 (fragment) 組成完整一則）。</param>
    /// <param name="recvTsMs">本機收到時間。由呼叫端傳入，讓 parser 保持「純函式」：同樣輸入永遠同樣輸出，單元測試與重播才可重現。</param>
    /// <param name="output">解析出的 tick 會 Add 到這個 List。呼叫端應重複使用同一個 List（先 Clear）避免每則訊息都配置。</param>
    /// <param name="info">Error 時為錯誤說明；Invalid 時為原因；其他為 null。</param>
    public OkxMessageKind Parse(ReadOnlySpan<byte> utf8, long recvTsMs, List<TradeTick> output, out string? info)
    {
        info = null;
        int countBefore = output.Count;

        try
        {
            var reader = new Utf8JsonReader(utf8);

            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                info = "root is not a JSON object";
                return OkxMessageKind.Invalid;
            }

            string? evt = null;
            string? code = null;
            string? msg = null;
            bool sawData = false;

            // 只掃描最外層物件的屬性。巢狀的 arg / data 要嘛自己處理、要嘛 Skip。
            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                    break;

                // 此時 token 一定是 PropertyName（Utf8JsonReader 保證語法正確，否則會丟 JsonException）。
                if (reader.ValueTextEquals("data"u8))
                {
                    reader.Read();
                    if (reader.TokenType == JsonTokenType.StartArray)
                    {
                        ParseTradeArray(ref reader, recvTsMs, output);
                        sawData = true;
                    }
                    else if (reader.TokenType is JsonTokenType.StartObject)
                    {
                        reader.Skip();
                    }
                }
                else if (reader.ValueTextEquals("event"u8))
                {
                    reader.Read();
                    evt = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
                }
                else if (reader.ValueTextEquals("code"u8))
                {
                    reader.Read();
                    code = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
                }
                else if (reader.ValueTextEquals("msg"u8))
                {
                    reader.Read();
                    msg = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
                }
                else
                {
                    // 不認識的欄位 (arg、connId、id ...)：讀到它的值，若是巢狀就整段跳過。
                    reader.Read();
                    if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
                        reader.Skip();
                }
            }

            if (evt is not null)
            {
                switch (evt)
                {
                    case "subscribe":
                        return OkxMessageKind.Subscribed;
                    case "error":
                        info = $"code={code} msg={msg}";
                        return OkxMessageKind.Error;
                    default:
                        return OkxMessageKind.Other;
                }
            }

            return sawData ? OkxMessageKind.Trades : OkxMessageKind.Other;
        }
        catch (Exception ex) when (ex is JsonException or FormatException or InvalidOperationException)
        {
            // 現實考量：網路層偶爾會給你半截訊息、交易所偶爾改欄位。
            // 解析器「絕對不能讓例外跑出去殺掉接收迴圈」，否則一則壞訊息 = 整個行情中斷。
            // 同時「整則作廢」：把這則訊息已經加進去的 tick 全部移除，避免下游看到只有一半的資料。
            if (output.Count > countBefore)
                output.RemoveRange(countBefore, output.Count - countBefore);

            info = ex.Message;
            return OkxMessageKind.Invalid;
        }
    }

    private void ParseTradeArray(ref Utf8JsonReader reader, long recvTsMs, List<TradeTick> output)
    {
        // 為什麼 data 是陣列：OKX 說明「每次推播可能聚合多筆成交」，所以一則訊息 → 0..N 筆 tick。
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            if (reader.TokenType != JsonTokenType.StartObject)
                throw new FormatException("trade entry is not an object");

            output.Add(ParseTrade(ref reader, recvTsMs));
        }
    }

    private TradeTick ParseTrade(ref Utf8JsonReader reader, long recvTsMs)
    {
        string? instId = null;
        long tradeId = 0;
        long ts = 0;
        decimal px = 0;
        decimal sz = 0;
        var side = Side.Unknown;
        bool hasPx = false, hasSz = false, hasTs = false, hasTradeId = false;

        // 走到物件的 EndObject 時，Read() 為 true 但 TokenType != PropertyName → 迴圈結束，且 EndObject 已被消耗。
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            if (reader.ValueTextEquals("instId"u8))
            {
                reader.Read();
                instId = ReadInstId(ref reader);
            }
            else if (reader.ValueTextEquals("tradeId"u8))
            {
                reader.Read();
                tradeId = ReadQuotedLong(ref reader);
                hasTradeId = true;
            }
            else if (reader.ValueTextEquals("px"u8))
            {
                reader.Read();
                px = ReadQuotedDecimal(ref reader);
                hasPx = true;
            }
            else if (reader.ValueTextEquals("sz"u8))
            {
                reader.Read();
                sz = ReadQuotedDecimal(ref reader);
                hasSz = true;
            }
            else if (reader.ValueTextEquals("side"u8))
            {
                reader.Read();
                if (reader.ValueTextEquals("buy"u8)) side = Side.Buy;
                else if (reader.ValueTextEquals("sell"u8)) side = Side.Sell;
            }
            else if (reader.ValueTextEquals("ts"u8))
            {
                reader.Read();
                ts = ReadQuotedLong(ref reader);
                hasTs = true;
            }
            else
            {
                // count、source、seqId……目前用不到，跳過。
                reader.Read();
                if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
                    reader.Skip();
            }
        }

        // 欄位驗證：這也同時擋掉「訂閱到別的頻道、data 長得不一樣」的情況，避免產生 px=0 的垃圾 tick 汙染策略。
        if (instId is null || !hasPx || !hasSz || !hasTs || !hasTradeId)
            throw new FormatException("trade entry is missing required fields");

        return new TradeTick(instId, tradeId, px, sz, side, ts, recvTsMs);
    }

    /// <summary>
    /// instId 幾乎永遠等於上一則的 instId（我們只訂閱少數商品）。
    /// ValueTextEquals(string) 會直接比對 UTF-8 bytes 與字串，不配置新字串；命中就重用舊的 string 物件。
    /// 這就是「穩態下零配置」的來源。
    /// </summary>
    private string ReadInstId(ref Utf8JsonReader reader)
    {
        var cached = _lastInstId;
        if (cached is not null && reader.ValueTextEquals(cached))
            return cached;

        var s = reader.GetString() ?? throw new FormatException("instId is null");
        _lastInstId = s;
        return s;
    }

    // OKX 的數字都以「字串」傳送，例如 "px":"42219.9"，這是為了避免 JSON 數字被當成 double 而失真。
    // Utf8Parser 直接把 UTF-8 bytes 解析成 decimal/long，不必先轉成 string 再 decimal.Parse。
    private static decimal ReadQuotedDecimal(ref Utf8JsonReader reader)
    {
        if (reader.TokenType != JsonTokenType.String)
            throw new FormatException("expected a quoted decimal");

        var span = reader.ValueSpan;
        if (!Utf8Parser.TryParse(span, out decimal value, out int consumed) || consumed != span.Length)
            throw new FormatException("invalid decimal");

        return value;
    }

    private static long ReadQuotedLong(ref Utf8JsonReader reader)
    {
        if (reader.TokenType != JsonTokenType.String)
            throw new FormatException("expected a quoted integer");

        var span = reader.ValueSpan;
        if (!Utf8Parser.TryParse(span, out long value, out int consumed) || consumed != span.Length)
            throw new FormatException("invalid integer");

        return value;
    }
}
