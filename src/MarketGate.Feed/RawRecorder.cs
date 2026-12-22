using System.Text;

namespace MarketGate.Feed;

/// <summary>
/// 把交易所推來的「原始訊息」逐行存成 JSON Lines (.jsonl)：一行一則訊息。
///
/// ───────────── 為什麼要錄原始訊息？（面試必問、實務必做）─────────────
/// 現實問題：行情是「一次性」的，過去的那一秒不會再發生。
///   - 你的訂單簿昨天對不上交易所，但你無法叫交易所「把昨天 14:03 再推一次」。
///   - 你想用新版 parser 驗證有沒有 bug，但沒有真實資料可測。
///   - 單元測試如果連真實網路，就會不穩定（網路慢、交易所維護）、不可重現（每次資料不同）。
/// 錄下來之後：
///   1) 重播測試：同一份檔案每次都產生一樣的結果 → CI 可以穩定跑、bug 可以重現。
///   2) 真實資料才有的「髒東西」（欄位缺漏、順序怪、超大訊息）都被保留下來，比你手寫的測試資料更有殺傷力。
///   3) 事後除錯：出事時有一份「案發現場錄影」。實務上高頻公司會對所有行情做 24 小時抓包。
///
/// 為什麼用 JSONL：每行獨立，可以 append、可以用 head 或 wc -l 檢視、壞一行不影響其他行。
/// 為什麼這裡可以同步寫檔：這是「工具模式」(--record)，不是正式熱路徑；
///   正式系統的錄製會丟到另一個 Channel 由獨立執行緒寫，避免磁碟延遲拖慢接收。
/// </summary>
public sealed class RawRecorder : IDisposable
{
    private readonly FileStream _stream;
    private readonly int _maxMessages;
    private readonly Action _onDone;
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public RawRecorder(string path, int maxMessages, Action onDone)
    {
        var dir = Path.GetDirectoryName(Path.GetFullPath(path));
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);

        _stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.Read, bufferSize: 64 * 1024);
        _maxMessages = maxMessages;
        _onDone = onDone;
    }

    public void OnRawMessage(ReadOnlySpan<byte> utf8)
    {
        if (_count >= _maxMessages) return;

        // JSONL 的前提是「一則訊息不含換行」。OKX 的 JSON 是單行，但還是防禦一下，避免產出壞檔。
        if (utf8.Contains((byte)'\n')) return;

        _stream.Write(utf8);
        _stream.WriteByte((byte)'\n');

        if (Interlocked.Increment(ref _count) == _maxMessages)
        {
            _stream.Flush();
            // 不要在接收迴圈的呼叫堆疊裡直接 Cancel（會同步觸發一串回呼）；丟到 ThreadPool 比較乾淨。
            Task.Run(_onDone);
        }
    }

    public void Dispose() => _stream.Dispose();
}
