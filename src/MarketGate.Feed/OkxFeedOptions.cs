namespace MarketGate.Feed;

/// <summary>
/// 連線與心跳的參數。集中成一個 record，而不是散落在程式碼裡的魔術數字。
/// 為什麼：現實中你會想「調」這些值（例如在網路不穩的環境把 PongTimeout 拉長），
///        而測試時也能傳入很短的值，讓「心跳逾時」的測試在 1 秒內跑完。
/// </summary>
public sealed record OkxFeedOptions
{
    /// <summary>
    /// OKX v5 公開行情 WebSocket（trades 屬於 public 服務，官方文件 URL Path: /ws/v5/public）。
    /// 私有頻道（下單、帳戶）是 /ws/v5/private，需要簽名——Week 1 完全不碰，也不需要 API key。
    /// </summary>
    public Uri Url { get; init; } = new("wss://ws.okx.com/ws/v5/public");

    public string InstId { get; init; } = "BTC-USDT";

    /// <summary>
    /// 收到最後一則訊息後，閒置多久就主動送 "ping"。
    /// OKX 文件：超過 30 秒沒有資料推送，連線會被伺服器切斷；建議計時器 N 秒（N &lt; 30）。
    /// 熱門商品 (BTC-USDT) 幾乎不會閒置，但冷門商品、凌晨時段、或訂閱成功但商品暫停交易時會。
    /// </summary>
    public TimeSpan PingAfterIdle { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// 送出 ping 後，多久內必須收到任何訊息（通常是 "pong"），否則視為連線已死、主動重連。
    /// 15 + 10 = 25 秒 &lt; 30 秒，比伺服器的切線門檻更早發現問題。
    /// </summary>
    public TimeSpan PongTimeout { get; init; } = TimeSpan.FromSeconds(10);

    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);

    public TimeSpan ReconnectBaseDelay { get; init; } = TimeSpan.FromSeconds(1);
    public TimeSpan ReconnectMaxDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>連線撐過這麼久才算「穩定」，之後的斷線才把退避次數歸零。</summary>
    public TimeSpan StableAfter { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>單則訊息上限。防禦用：不讓異常大的訊息把記憶體吃光。</summary>
    public int MaxMessageBytes { get; init; } = 4 * 1024 * 1024;

    public static OkxFeedOptions FromEnvironment()
    {
        var opt = new OkxFeedOptions();
        var url = Environment.GetEnvironmentVariable("OKX_WS_URL");
        var inst = Environment.GetEnvironmentVariable("OKX_INST_ID");
        if (!string.IsNullOrWhiteSpace(url)) opt = opt with { Url = new Uri(url) };
        if (!string.IsNullOrWhiteSpace(inst)) opt = opt with { InstId = inst };

        // 測試用：把心跳門檻調很短（例如 2 秒），就能在不等 15 秒的情況下親眼看到 ping/pong 與逾時重連。
        // 為什麼要能「調小」：可觀察性——如果一個機制要等 15 秒才會發生，你就很難在開發時驗證它真的有在運作。
        if (double.TryParse(Environment.GetEnvironmentVariable("OKX_PING_AFTER_IDLE_SECONDS"), out var idle) && idle > 0)
            opt = opt with { PingAfterIdle = TimeSpan.FromSeconds(idle) };
        if (double.TryParse(Environment.GetEnvironmentVariable("OKX_PONG_TIMEOUT_SECONDS"), out var pong) && pong > 0)
            opt = opt with { PongTimeout = TimeSpan.FromSeconds(pong) };
        return opt;
    }
}

