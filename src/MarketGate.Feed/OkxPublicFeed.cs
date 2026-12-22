using System.Net.WebSockets;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using MarketGate.Core;

namespace MarketGate.Feed;

/// <summary>收到原始訊息時的回呼（錄製用）。用 ReadOnlySpan，呼叫端若要保留必須自己複製。</summary>
public delegate void RawMessageHandler(ReadOnlySpan<byte> utf8);

/// <summary>
/// OKX 公開 trades 頻道的接入器：連線 → 訂閱 → 接收 → 解析 → 寫入 Channel；
/// 出問題時（斷線、心跳逾時、伺服器關閉）自動以「指數退避＋抖動」重連。
///
/// 這個類別只做「把資料安全地送進 Channel」這一件事（單一職責）。
/// 它不知道策略、不知道訂單簿；下游怎麼用，是消費者的事。
/// 現實好處：之後換成 Binance 接入器，只要實作同樣「寫進 ChannelWriter&lt;TradeTick&gt;」的契約，下游完全不用改。
/// </summary>
public sealed partial class OkxPublicFeed
{
    // 為什麼 "ping" 要預先轉成 byte[] 放 static：心跳雖然低頻，但這是好習慣——常數不要每次重新配置。
    private static readonly byte[] PingBytes = "ping"u8.ToArray();

    // instId 只允許 OKX 命名字元（大寫字母、數字、連字號）。
    // 為什麼驗證：我們用字串拼接 JSON 訂閱訊息，若 instId 來自環境變數/設定檔，驗證可以避免格式被破壞（JSON 注入）。
    [GeneratedRegex("^[A-Z0-9]+(-[A-Z0-9]+)*$")]
    private static partial Regex InstIdPattern();

    private readonly OkxFeedOptions _opt;
    private readonly ChannelWriter<TradeTick> _writer;
    private readonly FeedStats _stats;
    private readonly OkxMessageParser _parser = new();
    private readonly List<TradeTick> _ticks = new(capacity: 64); // 重複使用，避免每則訊息配置 List

    // 接收緩衝區：重複使用、必要時倍增。為什麼不是每則訊息 new byte[]：
    // 高峰期每秒數千則，每則 new 一個陣列 = 持續製造垃圾 = GC 壓力。
    private byte[] _buffer = new byte[16 * 1024];

    // 心跳狀態：接收迴圈（寫）與心跳迴圈（讀）在不同執行緒，所以全部用 Volatile 存取。
    private long _lastRecvTick;   // 最近一次收到任何訊息的 Environment.TickCount64
    private long _pingSentTick;   // 已送出 ping 的時間；0 = 沒有等待中的 ping

    public RawMessageHandler? RawTap { get; set; }

    public OkxPublicFeed(OkxFeedOptions options, ChannelWriter<TradeTick> writer, FeedStats stats)
    {
        if (!InstIdPattern().IsMatch(options.InstId))
            throw new ArgumentException($"invalid instId: {options.InstId}", nameof(options));

        _opt = options;
        _writer = writer;
        _stats = stats;
    }

    /// <summary>
    /// 長駐執行：一直重連，直到 ct 被取消。
    ///
    /// 為什麼一定要自動重連：
    ///   WebSocket 在現實中一定會斷——家裡 Wi-Fi 閃一下、ISP 重撥、交易所重啟或維護、30 秒無資料被踢。
    ///   沒有自動重連的行情程式，等於每天要人工重啟；半夜斷線，策略就用「過期價格」跑到天亮。
    ///
    /// 為什麼退避 (backoff) 要「指數成長」且「加抖動 (jitter)」：
    ///   - 指數成長：如果是交易所故障，每秒猛連只會被擋，甚至被封 IP（OKX 限制：每 IP 每秒 3 次連線請求）。
    ///   - 抖動：如果有 100 個客戶端同時斷線又用同樣的間隔重連，會同時湧入，形成「驚群 (thundering herd)」。
    ///     加上隨機抖動讓大家錯開。
    ///   - 連線穩定超過 StableAfter 才歸零：避免「連上 1 秒就斷」的抖動連線被誤判為已恢復。
    /// </summary>
    public async Task RunAsync(CancellationToken ct)
    {
        int attempt = 0;

        while (!ct.IsCancellationRequested)
        {
            long startedTick = Environment.TickCount64;

            try
            {
                await RunOneSessionAsync(ct);
                Log.Warn("session ended (server closed the connection)");
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break; // 使用者要求停止（Ctrl+C），不是錯誤
            }
            catch (Exception ex)
            {
                // 為什麼 catch 所有例外：不論是 DNS 失敗、TLS 失敗、被 Abort、解析爆炸，
                // 這個 loop 的唯一任務就是「讓行情回來」。例外要被記錄，但不能讓整個程序結束。
                Log.Warn($"session error: {ex.GetType().Name}: {ex.Message}");
            }

            _stats.IncReconnects();

            long livedMs = Environment.TickCount64 - startedTick;
            attempt = livedMs >= _opt.StableAfter.TotalMilliseconds ? 0 : attempt + 1;

            var delay = ComputeBackoff(Math.Max(0, attempt - 1), _opt);
            Log.Info($"reconnecting in {delay.TotalSeconds:F1}s (attempt {attempt})");

            try
            {
                await Task.Delay(delay, ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    /// <summary>退避時間 = 一半固定 + 一半隨機（"equal jitter"）。attempt 0 → ~1s，1 → ~2s，2 → ~4s … 上限 ReconnectMaxDelay。</summary>
    public static TimeSpan ComputeBackoff(int attempt, OkxFeedOptions opt)
    {
        double exp = opt.ReconnectBaseDelay.TotalMilliseconds * Math.Pow(2, Math.Min(attempt, 10));
        double capped = Math.Min(opt.ReconnectMaxDelay.TotalMilliseconds, exp);
        double half = capped / 2;
        return TimeSpan.FromMilliseconds(half + Random.Shared.NextDouble() * half);
    }

    private async Task RunOneSessionAsync(CancellationToken ct)
    {
        // ClientWebSocket 一旦 Abort 或出錯就不能重用，所以「每個 session 一個新的 ws」。
        using var ws = new ClientWebSocket();

        // 關掉 .NET 內建的 WebSocket ping frame（協定層心跳），改用 OKX 規定的「應用層 "ping" 字串」。
        // 為什麼：OKX 文件的存活機制是送文字 "ping"、收文字 "pong"。我們自己掌握這套機制，
        //        才能精確控制「多久沒資料就判定死亡」，也才能在 log/統計中看到它。
        ws.Options.KeepAliveInterval = TimeSpan.Zero;

        // 連線逾時：沒有它，在黑洞網路（封包被丟棄）下 ConnectAsync 可能卡到作業系統逾時（數十秒到數分鐘）。
        using (var connectCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            connectCts.CancelAfter(_opt.ConnectTimeout);
            await ws.ConnectAsync(_opt.Url, connectCts.Token);
        }

        Log.Info($"connected to {_opt.Url}");

        long now = Environment.TickCount64;
        Volatile.Write(ref _lastRecvTick, now);
        Volatile.Write(ref _pingSentTick, 0);

        // 為什麼「每次重連都要重新訂閱」：訂閱狀態存在伺服器的「連線」上，新連線 = 沒有任何訂閱。
        // 很多初學者的 bug：重連成功、但忘了訂閱 → 程式看起來活著卻再也沒有資料。
        await SendTextAsync(ws, BuildSubscribeMessage(_opt.InstId), ct);

        using var sessionCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var heartbeat = HeartbeatLoopAsync(ws, sessionCts.Token);

        try
        {
            await ReceiveLoopAsync(ws, sessionCts.Token);
        }
        finally
        {
            // 不論正常結束或例外，都要先停掉心跳 loop，避免它在已關閉的 ws 上繼續送 ping。
            sessionCts.Cancel();
            try { await heartbeat; }
            catch { /* 心跳失敗只代表連線已壞，主流程的例外才是重點 */ }

            if (ws.State == WebSocketState.Open)
            {
                // 禮貌關閉：告訴伺服器「我是正常離開」，伺服器可以立刻釋放連線資源（也不佔用你的連線額度）。
                try
                {
                    using var closeCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", closeCts.Token);
                }
                catch { /* 關不掉就算了，using 會 Dispose */ }
            }
        }
    }

    private static string BuildSubscribeMessage(string instId) =>
        $"{{\"op\":\"subscribe\",\"args\":[{{\"channel\":\"trades\",\"instId\":\"{instId}\"}}]}}";

    /// <summary>
    /// 心跳迴圈（獨立的 Task）。
    ///
    /// 為什麼心跳要獨立於接收迴圈：
    ///   常見直覺是「對 ReceiveAsync 設逾時，逾時就送 ping」。但 ClientWebSocket 有個陷阱：
    ///   取消正在進行的 ReceiveAsync 會讓整個 WebSocket 被 Abort（連線直接死亡）。
    ///   所以正確做法是：接收迴圈只管收、順便更新「最後收到時間」；心跳迴圈每秒看一次這個時間。
    ///
    /// 這解決的現實問題：「半開連線 (half-open connection)」。
    ///   例如路由器重開、行動網路切換、NAT 表被清掉：你的程式以為還連著，作業系統卻不會通知，
    ///   ReceiveAsync 會永遠等下去。沒有心跳，你的行情就「靜止」，但程式毫無錯誤——
    ///   策略會拿著 10 分鐘前的價格繼續下單。心跳逾時 → 主動 Abort → 觸發重連，是唯一可靠的偵測方式。
    /// </summary>
    private async Task HeartbeatLoopAsync(ClientWebSocket ws, CancellationToken ct)
    {
        long idleMs = (long)_opt.PingAfterIdle.TotalMilliseconds;
        long pongMs = (long)_opt.PongTimeout.TotalMilliseconds;

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        while (await timer.WaitForNextTickAsync(ct))
        {
            long now = Environment.TickCount64;
            long pingSent = Volatile.Read(ref _pingSentTick);

            if (pingSent != 0)
            {
                // 已送出 ping，在等任何回應。接收迴圈只要收到「任何」訊息就會把 _pingSentTick 清零。
                if (now - pingSent > pongMs)
                {
                    Log.Warn($"no response {pongMs / 1000}s after ping -> aborting connection");
                    ws.Abort(); // 讓正在等待的 ReceiveAsync 立即丟例外，外層 RunAsync 會重連
                    return;
                }
            }
            else if (now - Volatile.Read(ref _lastRecvTick) > idleMs)
            {
                // ClientWebSocket 不允許同時有兩個 SendAsync。這裡是訂閱之後「唯一」的送出點，所以安全。
                await SendTextAsync(ws, PingBytes, ct);
                Volatile.Write(ref _pingSentTick, now);
                _stats.IncPingsSent();
            }
        }
    }

    private async Task ReceiveLoopAsync(ClientWebSocket ws, CancellationToken ct)
    {
        while (ws.State == WebSocketState.Open)
        {
            var (length, type) = await ReceiveMessageAsync(ws, ct);

            // 任何訊息都代表「連線是活的」：更新時間、清除等待中的 ping。
            Volatile.Write(ref _lastRecvTick, Environment.TickCount64);
            Volatile.Write(ref _pingSentTick, 0);

            if (type == WebSocketMessageType.Close)
            {
                Log.Warn($"server sent Close: {ws.CloseStatus} {ws.CloseStatusDescription}");
                return;
            }

            if (type != WebSocketMessageType.Text)
                continue; // OKX 行情走文字訊息；二進位不處理

            _stats.IncMessages();

            // 為什麼把「解析」抽成同步方法 ParseFrame：
            //   Span<byte> 是 ref struct，不能跨越 await 存活（C# 編譯器會直接拒絕）。
            //   這剛好是個好設計提示：解析是純 CPU 工作、不需要 async；把它關在同步方法裡，
            //   async 的部分只剩「寫進 Channel」這一個真的可能需要等待的動作。
            var kind = ParseFrame(length, out var info);
            if (kind is null)
                continue; // 是 pong，已在 ParseFrame 內處理

            switch (kind.Value)
            {
                case OkxMessageKind.Trades:
                    _stats.AddTradesParsed(_ticks.Count);
                    foreach (var tick in _ticks)
                        await PublishAsync(tick, ct);
                    break;

                case OkxMessageKind.Subscribed:
                    Log.Info($"subscribed: trades {_opt.InstId}");
                    break;

                case OkxMessageKind.Error:
                    // 例如 60012（請求格式錯）、訂閱了不存在的商品。這是「設定問題」不是「網路問題」，
                    // 無限重連也不會好。Week 1 先丟例外讓它退避重連並留下醒目的 log；
                    // 正式系統會區分「可重試」與「致命」錯誤，致命錯誤直接告警並停止。
                    throw new InvalidOperationException($"OKX error event: {info}");

                case OkxMessageKind.Invalid:
                    // 壞訊息：計數、記錄一次、繼續。千萬不要因為一則壞訊息就斷線。
                    _stats.IncParseErrors();
                    Log.Warn($"invalid message ignored: {info}");
                    break;

                default:
                    break;
            }
        }
    }

    /// <summary>處理 _buffer 內一則完整訊息：判斷 pong → 錄製 → 解析。回傳 null 代表是 pong。</summary>
    private OkxMessageKind? ParseFrame(int length, out string? info)
    {
        info = null;
        var span = new ReadOnlySpan<byte>(_buffer, 0, length);

        if (OkxMessageParser.IsPong(span))
        {
            _stats.IncPongsReceived();
            return null;
        }

        // 錄製點：在解析「之前」就抓原始 bytes。
        // 為什麼錄原始訊息而不是錄解析後的 tick：
        //   之後 parser 有 bug 或改版時，原始訊息可以「重新解析」；只留 tick 的話，錯誤已經被烘進資料裡，無法回溯。
        RawTap?.Invoke(span);

        long recvTsMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        _ticks.Clear();
        return _parser.Parse(span, recvTsMs, _ticks, out info);
    }

    /// <summary>
    /// 把 tick 寫進 Channel——整個接入層最重要的一行。
    ///
    /// 先 TryWrite（同步、不配置、不排程），失敗代表 Channel 滿了，才走 await WriteAsync。
    ///
    /// 為什麼要有「有界 (bounded)」＋「背壓 (backpressure)」：
    ///   行情是「突發」的：平常每秒 50 筆，大行情每秒 5,000 筆（100 倍）。
    ///   如果消費端（策略、寫資料庫、訂單簿）一時處理不完：
    ///     - 無界佇列：記憶體無限成長 → 延遲越積越大（你處理的是 30 秒前的價格）→ 最終 OOM 整個程序死掉。
    ///     - 有界佇列＋Wait（本專案的選擇）：佇列滿了，這裡的 await 會暫停接收迴圈 →
    ///       不再從 socket 讀資料 → TCP 接收窗口變滿 → 伺服器端也被迫減速。壓力一路傳回源頭，系統是「慢，但不會爆、不會悄悄丟資料」。
    ///   ChannelFullHits 這個計數就是警報：它不是 0，代表消費端已經跟不上，該去優化或擴容。
    ///
    /// 注意（現實取捨）：如果真的卡住超過心跳門檻，伺服器會因為「沒有收到你的回應」而切線——
    ///   這是 Wait 策略的副作用，也是為什麼 Channel 容量要夠大（吸收突發）、消費端要夠快。
    ///   對「最新報價 (ticker/best bid-ask)」這類只在乎最新值的資料，應改用 DropOldest（合併舊值）；
    ///   但「成交 (trades)」每一筆都有意義（算成交量、VWAP），所以我們選擇不丟、寧可變慢。實驗見 Lab 專案。
    /// </summary>
    private ValueTask PublishAsync(TradeTick tick, CancellationToken ct)
    {
        if (_writer.TryWrite(tick))
            return ValueTask.CompletedTask;

        _stats.IncChannelFullHits();
        return _writer.WriteAsync(tick, ct);
    }

    /// <summary>
    /// 收一則「完整」訊息。WebSocket 的一則訊息可能被切成多個 frame，必須收到 EndOfMessage 才算完整。
    /// 如果只收一次就去解析，大訊息（例如訂單簿快照）會是半截 JSON → 解析失敗。
    /// </summary>
    private async Task<(int Length, WebSocketMessageType Type)> ReceiveMessageAsync(ClientWebSocket ws, CancellationToken ct)
    {
        int total = 0;
        while (true)
        {
            if (total == _buffer.Length)
            {
                if (_buffer.Length >= _opt.MaxMessageBytes)
                    throw new InvalidOperationException($"message exceeds {_opt.MaxMessageBytes} bytes");

                Array.Resize(ref _buffer, _buffer.Length * 2); // 倍增：攤提後每個 byte 只複製常數次
            }

            // 用 Memory<byte> 版本的 ReceiveAsync（回傳 ValueTask）——同步完成時不配置 Task 物件。
            var result = await ws.ReceiveAsync(_buffer.AsMemory(total), ct);
            total += result.Count;

            if (result.MessageType == WebSocketMessageType.Close)
                return (total, WebSocketMessageType.Close);

            if (result.EndOfMessage)
                return (total, result.MessageType);
        }
    }

    private static ValueTask SendTextAsync(ClientWebSocket ws, string text, CancellationToken ct) =>
        ws.SendAsync(Encoding.UTF8.GetBytes(text).AsMemory(), WebSocketMessageType.Text, true, ct);

    private static ValueTask SendTextAsync(ClientWebSocket ws, byte[] utf8, CancellationToken ct) =>
        ws.SendAsync(utf8.AsMemory(), WebSocketMessageType.Text, true, ct);
}
