using System.Threading.Channels;
using MarketGate.Core;

namespace MarketGate.Feed;

/// <summary>
/// Channel 的消費端。Week 1 只做「統計＋印前幾筆」；Week 2 起，這個位置會換成訂單簿引擎、
/// Week 3 換成 TCP/UDP Publisher。重點是：生產者與消費者只靠 Channel 溝通，彼此不知道對方的存在。
/// </summary>
public class TradeConsumer
{
    /// <summary>
    /// 為什麼用「WaitToReadAsync + TryRead 內層迴圈」而不是 await foreach (ReadAllAsync)：
    ///   行情突發時，Channel 裡通常已經積了很多筆。TryRead 是同步呼叫，可以一口氣把積壓全部讀完，
    ///   只有在「真的沒資料了」才 await 一次。這樣每筆 tick 不需要經過一次 async 狀態機的切換，
    ///   在高峰期吞吐量更高、延遲更穩。（功能上兩者等價，這是熱路徑的常見寫法。）
    ///
    /// 為什麼收工條件是「Channel 被 Complete」而不是取消權杖：
    ///   正確的關閉順序：停止生產者 → Complete(writer) → 消費者把剩下的資料「處理完」→ 自然結束。
    ///   如果直接取消消費者，Channel 裡殘留的 tick 就被丟掉了——對於要寫入資料庫或對帳的系統，這是遺失資料。
    /// </summary>
    public static async Task RunAsync(ChannelReader<TradeTick> reader, FeedStats stats, int printFirst = 5)
    {
        int printed = 0;

        while (await reader.WaitToReadAsync())
        {
            while (reader.TryRead(out var tick))
            {
                stats.IncTradesConsumed();
                stats.SetLastPrice(tick.Price);
                stats.RecordLatency(tick.RecvTsMs - tick.ExchangeTsMs);

                if (printed < printFirst)
                {
                    printed++;
                    // 先印幾筆「肉眼驗證」：價格是不是合理？方向對不對？這是接新資料源時最便宜的 sanity check。
                    Log.Info($"tick #{printed}: {tick.InstId} id={tick.TradeId} {tick.Side} {tick.Size} @ {tick.Price}");
                }
            }
        }
        Log.Info("consumer drained and finished");
    }
}
