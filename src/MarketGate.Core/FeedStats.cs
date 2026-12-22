namespace MarketGate.Core;

/// <summary>
/// 行情接入層的「儀表板」計數器。
///
/// 為什麼一開始就要做統計（而不是之後再說）：
///   現實中行情系統最可怕的不是當機（當機你會知道），而是「默默變差」：
///   連線還在、程式沒掛，但訊息變慢、佇列越積越多、悄悄重連了 20 次。
///   沒有這些數字，你只會在虧錢之後才發現。這些計數器就是未來 Week 7 監控／告警的資料來源。
///
/// 為什麼用 Interlocked / Volatile 而不是 lock：
///   接收執行緒、消費執行緒、報表執行緒會同時讀寫這些數字。
///   Interlocked 是 CPU 原子指令，沒有鎖競爭，熱路徑 (每則訊息) 加一個數字只要幾奈秒。
/// </summary>
public sealed class FeedStats
{
    private long _messages;
    private long _tradesParsed;
    private long _tradesConsumed;
    private long _parseErrors;
    private long _channelFullHits;
    private long _reconnects;
    private long _pingsSent;
    private long _pongsReceived;
    private long _latencySumMs;
    private long _latencyCount;
    private long _latencyMaxMs;
    private long _lastPriceBits;

    public long Messages => Volatile.Read(ref _messages);
    public long TradesParsed => Volatile.Read(ref _tradesParsed);
    public long TradesConsumed => Volatile.Read(ref _tradesConsumed);
    public long ParseErrors => Volatile.Read(ref _parseErrors);
    public long ChannelFullHits => Volatile.Read(ref _channelFullHits);
    public long Reconnects => Volatile.Read(ref _reconnects);
    public long PingsSent => Volatile.Read(ref _pingsSent);
    public long PongsReceived => Volatile.Read(ref _pongsReceived);

    /// <summary>已解析但尚未被消費的 tick 數 ≈ Channel 目前深度。持續上升 = 消費端跟不上 = 該告警。</summary>
    public long QueueDepthApprox => TradesParsed - TradesConsumed;

    public double LastPrice => BitConverter.Int64BitsToDouble(Volatile.Read(ref _lastPriceBits));

    public void IncMessages() => Interlocked.Increment(ref _messages);
    public void AddTradesParsed(int n) => Interlocked.Add(ref _tradesParsed, n);
    public void IncTradesConsumed() => Interlocked.Increment(ref _tradesConsumed);
    public void IncParseErrors() => Interlocked.Increment(ref _parseErrors);
    public void IncChannelFullHits() => Interlocked.Increment(ref _channelFullHits);
    public void IncReconnects() => Interlocked.Increment(ref _reconnects);
    public void IncPingsSent() => Interlocked.Increment(ref _pingsSent);
    public void IncPongsReceived() => Interlocked.Increment(ref _pongsReceived);

    /// <summary>
    /// 最後成交價只用於「顯示」，所以用 double 的位元存進 long，就能用原子操作讀寫，不必上鎖。
    /// （decimal 有 16 bytes，無法原子讀寫；要精確值請從 TradeTick 本身拿，不要從統計拿。）
    /// </summary>
    public void SetLastPrice(decimal price) =>
        Volatile.Write(ref _lastPriceBits, BitConverter.DoubleToInt64Bits((double)price));

    /// <summary>
    /// 記錄一筆「本機收到時間 − 交易所時間」。
    /// 注意：這包含你的電腦與交易所的時鐘誤差。若本機時鐘沒對時 (NTP)，數字可能是負的或偏大。
    /// 它用來看「趨勢」(突然從 50ms 變 2000ms = 網路或佇列出問題)，不是精準的單程延遲。
    /// </summary>
    public void RecordLatency(long ms)
    {
        Interlocked.Add(ref _latencySumMs, ms);
        Interlocked.Increment(ref _latencyCount);

        long current;
        while (ms > (current = Volatile.Read(ref _latencyMaxMs)))
        {
            if (Interlocked.CompareExchange(ref _latencyMaxMs, ms, current) == current)
                break;
        }
    }

    /// <summary>取出並重置「這一個視窗」的延遲統計（報表每秒呼叫一次）。</summary>
    public (double AvgMs, long MaxMs, long Count) TakeLatencyWindow()
    {
        long sum = Interlocked.Exchange(ref _latencySumMs, 0);
        long count = Interlocked.Exchange(ref _latencyCount, 0);
        long max = Interlocked.Exchange(ref _latencyMaxMs, long.MinValue);
        if (count == 0) return (0, 0, 0);
        return ((double)sum / count, max, count);
    }

    public FeedStats()
    {
        _latencyMaxMs = long.MinValue;
    }
}
