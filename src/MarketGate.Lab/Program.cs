using System.Diagnostics;
using System.Threading.Channels;

// ════════════════════════════════════════════════════════════════════════════
//  實驗 1：Channel 背壓 (backpressure) —— 用「模擬的行情爆量」比較四種佇列策略
// ════════════════════════════════════════════════════════════════════════════
//
//  現實情境（OKX 為例）：
//    平常 BTC-USDT 每秒幾筆到幾十筆成交；遇到大行情（重大新聞、爆倉瀑布），
//    訊息量可以在幾秒內放大 50–100 倍。你的消費端（寫資料庫、更新訂單簿、跑策略）
//    不可能永遠比爆量快。問題是：「處理不完的時候，系統要怎麼表現？」
//
//  本實驗：生產者以「盡可能快」的速度灌入 300,000 筆（模擬爆量），
//          消費者每筆花 3 微秒處理（模擬較慢的下游），比較四種策略：
//
//    1. Unbounded       無界佇列      → 生產者永遠不被擋，佇列無限長大
//    2. Bounded + Wait  有界、滿了等  → 生產者被擋住（背壓），不丟資料
//    3. Bounded + DropOldest 有界、丟最舊 → 生產者不被擋，丟舊資料，保留最新
//    4. Bounded + DropWrite  有界、丟最新 → 生產者不被擋，丟新資料，保留舊的
//
//  你要觀察的數字（執行後對照下方「怎麼讀結果」）：
//    - 最大深度 (maxDepth)      ：記憶體壓力。無界會衝到數十萬 → 現實中就是 OOM 的前兆。
//    - 平均/最大排隊延遲 (µs→ms)：「資料在佇列裡等了多久才被處理」。這是交易系統最在意的數字：
//                                 處理到 2 秒前的價格，比沒有價格更危險（因為你以為它是最新的）。
//    - 丟棄數 (dropped)         ：資料遺失量。
//    - 生產者耗時               ：生產者有沒有被擋住（背壓傳回源頭的證據）。
//
//  怎麼讀結果（典型）：
//    Unbounded：生產者幾乎瞬間做完，但 maxDepth ≈ 300,000、排隊延遲高達數百毫秒到秒級 → 「快但在處理過期資料，且吃光記憶體」。
//    Wait      ：生產者耗時 ≈ 消費總時間，maxDepth ≤ 容量，丟棄 0，排隊延遲被容量上限住 → 「慢但可控、不丟、不爆」。
//    DropOldest：生產者不受影響，maxDepth ≤ 容量，丟棄很多，但消費到的永遠是「最新」資料 → 適合報價 (best bid/ask)。
//    DropWrite ：丟的是新資料，留下舊的 → 多數交易場景不想要，列出來是讓你理解「為什麼不選它」。
//
//  選擇建議（本專案）：成交 trades 每筆都有意義 → Wait；最新報價 → DropOldest（Week 2 訂單簿會再討論）。

const int Total = 300_000;     // 模擬爆量的筆數
const int Capacity = 10_000;   // 有界佇列容量
const double WorkMicros = 3;   // 消費者每筆處理時間（微秒）

Console.WriteLine($"Channel 背壓實驗：總筆數 {Total:N0}，容量 {Capacity:N0}，消費者每筆 {WorkMicros} µs");
Console.WriteLine();
Console.WriteLine($"{"策略",-24}{"生產者耗時",12}{"消費總耗時",12}{"最大深度",10}{"丟棄",10}{"排隊延遲 avg",16}{"排隊延遲 max",16}");

await RunAsync("Unbounded", Channel.CreateUnbounded<Item>(new UnboundedChannelOptions { SingleReader = true, SingleWriter = true }), null);

await RunWithBoundedAsync("Bounded + Wait", BoundedChannelFullMode.Wait);
await RunWithBoundedAsync("Bounded + DropOldest", BoundedChannelFullMode.DropOldest);
await RunWithBoundedAsync("Bounded + DropWrite", BoundedChannelFullMode.DropWrite);

Console.WriteLine();
Console.WriteLine("完成。把 Capacity 改成 1_000 或 100_000、把 WorkMicros 改成 1 或 10，再跑一次，觀察每個欄位怎麼變。");

static async Task RunWithBoundedAsync(string name, BoundedChannelFullMode mode)
{
    var drops = new DropCounter();

    // 第二個參數 itemDropped：有丟資料時會被呼叫。為什麼一定要接：
    // 「靜默丟資料」是行情系統最糟的 bug 類型——你根本不知道發生過。至少要計數、要能告警。
    var channel = Channel.CreateBounded<Item>(
        new BoundedChannelOptions(Capacity)
        {
            FullMode = mode,
            SingleReader = true,
            SingleWriter = true,
        },
        itemDropped: _ => drops.Increment());

    await RunAsync(name, channel, drops);
}

static async Task RunAsync(string name, Channel<Item> channel, DropCounter? drops)
{
    long produced = 0;
    long consumed = 0;
    long maxDepth = 0;
    long waitTicksSum = 0;
    long waitTicksMax = 0;
    double producerSeconds = 0;

    var totalSw = Stopwatch.StartNew();

    var producer = Task.Run(async () =>
    {
        var sw = Stopwatch.StartNew();
        var writer = channel.Writer;
        for (int i = 0; i < Total; i++)
        {
            var item = new Item(i, Stopwatch.GetTimestamp());

            // 與 OkxPublicFeed.PublishAsync 相同的寫法：先 TryWrite（快路徑），失敗才 await（慢路徑 = 背壓發生）。
            if (!writer.TryWrite(item))
                await writer.WriteAsync(item);

            Interlocked.Increment(ref produced);
        }
        producerSeconds = sw.Elapsed.TotalSeconds;
        writer.Complete();
    });

    var consumer = Task.Run(async () =>
    {
        var reader = channel.Reader;
        while (await reader.WaitToReadAsync())
        {
            while (reader.TryRead(out var item))
            {
                long waited = Stopwatch.GetTimestamp() - item.EnqueueTimestamp;
                waitTicksSum += waited;
                if (waited > waitTicksMax) waitTicksMax = waited;

                consumed++;

                // 每 1024 筆量一次深度：深度 = 已生產 − 已消費 − 已丟棄
                if ((consumed & 1023) == 0)
                {
                    long depth = Volatile.Read(ref produced) - consumed - (drops?.Count ?? 0);
                    if (depth > maxDepth) maxDepth = depth;
                }

                BurnMicroseconds(WorkMicros); // 模擬下游處理（算指標、寫庫、更新訂單簿……）
            }
        }
    });

    await Task.WhenAll(producer, consumer);
    totalSw.Stop();

    double ticksToMs = 1000.0 / Stopwatch.Frequency;
    double avgWaitMs = consumed == 0 ? 0 : waitTicksSum * ticksToMs / consumed;
    double maxWaitMs = waitTicksMax * ticksToMs;

    Console.WriteLine(
        $"{name,-24}{producerSeconds,11:F2}s{totalSw.Elapsed.TotalSeconds,11:F2}s{maxDepth,10:N0}{drops?.Count ?? 0,10:N0}{avgWaitMs,13:F1} ms{maxWaitMs,13:F1} ms");
}

// 用「忙等」模擬固定的處理時間。為什麼不用 Thread.Sleep / Task.Delay：
// 它們的最小粒度是毫秒級（系統計時器解析度），沒辦法精確表示「3 微秒」；忙等才能精準佔用 CPU 3 µs，
// 這也比較像真實的 CPU 密集下游工作。
static void BurnMicroseconds(double micros)
{
    long target = (long)(micros * Stopwatch.Frequency / 1_000_000.0);
    long start = Stopwatch.GetTimestamp();
    while (Stopwatch.GetTimestamp() - start < target) { }
}

/// <summary>佇列元素：編號 + 入列時間。入列時間讓我們量到「資料在佇列裡等了多久」。</summary>
internal readonly record struct Item(long Id, long EnqueueTimestamp);

internal sealed class DropCounter
{
    private long _count;
    public long Count => Volatile.Read(ref _count);
    public void Increment() => Interlocked.Increment(ref _count);
}
