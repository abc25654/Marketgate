using MarketGate.Core;

namespace MarketGate.Feed;

/// <summary>
/// 每秒印一行健康狀態。這是你的「眼睛」——Week 7 會把同樣的數字變成 /health API 與告警。
/// </summary>
public static class StatsReporter
{
    public static async Task RunAsync(FeedStats stats, CancellationToken ct)
    {
        long prevMessages = 0;
        long prevTrades = 0;

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                long messages = stats.Messages;
                long trades = stats.TradesConsumed;
                var (avgMs, maxMs, latCount) = stats.TakeLatencyWindow();

                // 為什麼每秒算「差值」：累計數字永遠上升看不出問題；每秒速率才能看出「突然變 0」(行情停了)
                // 或「突然暴增」(大行情) —— 這兩種都是需要人立刻知道的事。
                Log.Info(
                    $"msgs/s={messages - prevMessages,5} trades/s={trades - prevTrades,5} " +
                    $"| queue≈{stats.QueueDepthApprox,4} full={stats.ChannelFullHits} " +
                    $"| lat avg={avgMs,6:F0}ms max={(latCount == 0 ? 0 : maxMs),5}ms " +
                    $"| last={stats.LastPrice:F2} " +
                    $"| reconn={stats.Reconnects} bad={stats.ParseErrors} ping/pong={stats.PingsSent}/{stats.PongsReceived}");

                prevMessages = messages;
                prevTrades = trades;
            }
        }
        catch (OperationCanceledException)
        {
            // 正常結束
        }
    }
}
