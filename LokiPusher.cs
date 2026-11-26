using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LogNormalizer;

// Loki навсегда (не временно) отклоняет записи, если их время слишком сильно отстаёт
// от уже принятых данных этого стрима — повторная отправка тут не поможет никогда.
public sealed class LokiEntriesTooOldException(string message) : Exception(message);

public class LokiPusher
{
    private const int MaxAttempts = 3;
    private static readonly TimeSpan InitialRetryDelay = TimeSpan.FromSeconds(1);

    private readonly HttpClient _httpClient;
    private readonly string _pushUrl;

    public LokiPusher(string lokiBaseUrl)
    {
        _httpClient = new HttpClient();
        _pushUrl = "http://192.168.0.15:3100/loki/api/v1/push";
    }

    public async Task PushAsync(IReadOnlyList<LogRecord> records)
    {
        if (records.Count == 0)
            return;

        var payload = BuildPayload(records);
        var delay = InitialRetryDelay;
        Exception? lastError = null;

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            HttpResponseMessage? response = null;
            try
            {
                response = await _httpClient.PostAsJsonAsync(_pushUrl, payload);
            }
            catch (Exception ex)
            {
                lastError = ex; // сетевая ошибка/таймаут — попробуем ещё раз
            }

            if (response is not null)
            {
                if (response.IsSuccessStatusCode)
                    return;

                var errorBody = await response.Content.ReadAsStringAsync();

                // Отдельно от прочих 4xx: "entry too far behind" — это постоянный отказ
                // (данные слишком старые для текущей позиции стрима в Loki), а не сбой,
                // который можно повторить позже. Вызывающий код должен пропустить эти
                // записи и продолжить со следующего батча, а не блокировать весь файл.
                if ((int)response.StatusCode == 400 && errorBody.Contains("too far behind", StringComparison.OrdinalIgnoreCase))
                    throw new LokiEntriesTooOldException(errorBody);

                var error = new Exception($"Loki push failed: {(int)response.StatusCode} {errorBody}");

                // Прочие ошибки клиента (например, некорректный payload) повторной
                // отправкой не лечатся.
                if ((int)response.StatusCode is >= 400 and < 500)
                    throw error;

                lastError = error;
            }

            if (attempt == MaxAttempts)
                throw lastError ?? new Exception("Loki push failed after retries");

            await Task.Delay(delay);
            delay *= 2;
        }
    }

    private static LokiPushRequest BuildPayload(IReadOnlyList<LogRecord> records)
    {
        var streams = records
            .GroupBy(r => (r.Company, r.Level))
            .Select(group => new LokiStream
            {
                Stream = new Dictionary<string, string>
                {
                    ["company"] = group.Key.Company,
                    ["level"] = group.Key.Level,
                    ["job"] = "log-normalizer"
                },
                Values = group
                    .OrderBy(r => r.Timestamp)
                    .Select(r => new[]
                    {
                        ToUnixNanoseconds(r.Timestamp),
                        JsonSerializer.Serialize(new
                        {
                            thread = r.Thread,
                            logger = r.Logger,
                            message = r.Message,
                            source_file = r.SourceFile
                        })
                    })
                    .ToList()
            })
            .ToList();

        return new LokiPushRequest { Streams = streams };
    }

    private static string ToUnixNanoseconds(string isoTimestamp)
    {
        // Строки лога не содержат часового пояса, поэтому используем явно
        // сконфигурированное смещение (LogTimeZone), а не локальный TZ хост-машины —
        // иначе поведение будет зависеть от того, где именно запущен процесс.
        var dateTime = DateTime.Parse(isoTimestamp, CultureInfo.InvariantCulture, DateTimeStyles.None);
        var offsetTime = new DateTimeOffset(dateTime, LogTimeZone.Offset);
        var milliseconds = offsetTime.ToUnixTimeMilliseconds();
        var nanoseconds = milliseconds * 1_000_000L;
        return nanoseconds.ToString();
    }
}

public class LokiPushRequest
{
    [JsonPropertyName("streams")]
    public required List<LokiStream> Streams { get; set; }
}

public class LokiStream
{
    [JsonPropertyName("stream")]
    public required Dictionary<string, string> Stream { get; set; }

    [JsonPropertyName("values")]
    public required List<string[]> Values { get; set; }
}
