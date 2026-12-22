namespace MarketGate.Feed;

/// <summary>
/// 極簡 logger。為什麼不直接 Console.WriteLine：
///   1) 每行都帶 UTC 時間戳：事後對時間線（「幾點斷線、幾點重連」）是除錯行情問題的第一步。
///   2) 集中一個出口：之後要換成 Microsoft.Extensions.Logging / Serilog，只改這裡。
/// 注意：Console 寫入是同步且會鎖，不要在「每則訊息」的熱路徑上呼叫；
///       只在連線事件、錯誤、每秒統計這類低頻事件使用。
/// </summary>
public static class Log
{
    public static void Info(string message) => Write("INFO ", message);
    public static void Warn(string message) => Write("WARN ", message);

    private static void Write(string level, string message) =>
        Console.WriteLine($"{DateTime.UtcNow:HH:mm:ss.fff}Z {level} {message}");
}
