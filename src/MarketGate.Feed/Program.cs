using System.Threading.Channels;
using MarketGate.Core;
using MarketGate.Feed;

// 用法：
//   dotnet run --project src/MarketGate.Feed -- run [--seconds 60]
//   dotnet run --project src/MarketGate.Feed -- run --record tests/MarketGate.Tests/data/okx_trades_raw.jsonl --max-messages 1000
//
// 環境變數（見 .env.example）：OKX_WS_URL、OKX_INST_ID、CHANNEL_CAPACITY

string command = args.Length > 0 ? args[0] : "run";
if (command != "run")
{
    Console.WriteLine("usage: run [--seconds N] [--record <path> --max-messages N]");
    return 1;
}

int? seconds = ParseIntArg(args, "--seconds");
string? recordPath = ParseStringArg(args, "--record");
int maxMessages = ParseIntArg(args, "--max-messages") ?? 1000;

var options = OkxFeedOptions.FromEnvironment();
int capacity = int.TryParse(Environment.GetEnvironmentVariable("CHANNEL_CAPACITY"), out var c) ? c : 10_000;

// ───────────── 組裝（Composition Root）─────────────
// 為什麼所有物件都在 Program 裡 new：依賴關係一眼看完；各類別只依賴「介面/契約」(ChannelWriter) 而不是彼此。
// 這也是之後單元測試能輕易替換掉其中一塊的原因。
var stats = new FeedStats();

// 容量 10,000 的選擇邏輯：
//   平常 50 筆/秒 → 10,000 筆 = 200 秒的緩衝，非常寬裕；
//   極端 5,000 筆/秒 → 10,000 筆 = 2 秒的緩衝，足夠吸收消費端的短暫停頓（例如 GC、磁碟 flush）。
// 太小：一點抖動就觸發背壓；太大：真的卡住時，延遲積壓得更久才被發現。要靠 ChannelFullHits 與 queue 深度來調。
var channel = Channel.CreateBounded<TradeTick>(new BoundedChannelOptions(capacity)
{
    FullMode = BoundedChannelFullMode.Wait,   // 滿了就讓生產者等（背壓），不丟資料
    SingleWriter = true,                      // 只有接收迴圈一個寫入者
    SingleReader = true,                      // 只有消費者一個讀取者
    // 為什麼要宣告 SingleWriter/SingleReader：Channel 會改用更省鎖的內部實作，吞吐量更高。
    // 但這是你對編譯器的「承諾」——若之後多個執行緒同時寫入，行為未定義。改架構時要記得回來改。
});

var feed = new OkxPublicFeed(options, channel.Writer, stats);

using var cts = new CancellationTokenSource();

// Ctrl+C 優雅關閉：不要讓程序被硬殺，否則 Channel 裡的資料、檔案緩衝都來不及處理。
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    Log.Info("Ctrl+C received, shutting down...");
    cts.Cancel();
};

if (seconds is int s) cts.CancelAfter(TimeSpan.FromSeconds(s));

RawRecorder? recorder = null;
if (recordPath is not null)
{
    recorder = new RawRecorder(recordPath, maxMessages, onDone: () =>
    {
        Log.Info($"recorded {maxMessages} messages -> {recordPath}");
        cts.Cancel();
    });
    feed.RawTap = recorder.OnRawMessage;
    Log.Info($"recording up to {maxMessages} raw messages to {recordPath}");
}

Log.Info($"MarketGate feed starting: {options.InstId} @ {options.Url} (channel capacity {capacity})");

var consumerTask = TradeConsumer.RunAsync(channel.Reader, stats);
var reporterTask = StatsReporter.RunAsync(stats, cts.Token);

try
{
    await feed.RunAsync(cts.Token);
}
finally
{
    // 關閉順序（很重要）：生產者已停 → Complete 寫入端 → 消費者處理完殘留 → 結束。
    channel.Writer.TryComplete();
    await consumerTask;
    await reporterTask;
    recorder?.Dispose();
}

Log.Info($"done. messages={stats.Messages} trades={stats.TradesConsumed} reconnects={stats.Reconnects} bad={stats.ParseErrors}");
return 0;

static int? ParseIntArg(string[] args, string name)
{
    var v = ParseStringArg(args, name);
    return v is not null && int.TryParse(v, out var n) ? n : null;
}

static string? ParseStringArg(string[] args, string name)
{
    for (int i = 0; i < args.Length - 1; i++)
        if (args[i] == name) return args[i + 1];
    return null;
}

