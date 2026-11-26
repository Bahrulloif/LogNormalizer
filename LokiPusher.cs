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
    private const int MaxRateLimitAttempts = 6;
    private const int MaxErrorBodyLength = 300;
    private static readonly TimeSpan InitialRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    private readonly HttpClient _httpClient;
    private readonly string _pushUrl;

    public LokiPusher(string lokiBaseUrl)
    {
        _httpClient = new HttpClient();
        _pushUrl = $"{lokiBaseUrl.TrimEnd('/')}/loki/api/v1/push";
    }

    public async Task PushAsync(IReadOnlyList<LogRecord> records)
    {
        if (records.Count == 0)
            return;

        var payload = BuildPayload(records);
        var delay = InitialRetryDelay;
        Exception? lastError = null;
        var transientAttempts = 0;
        var rateLimitAttempts = 0;

        while (transientAttempts < MaxAttempts && rateLimitAttempts < MaxRateLimitAttempts)
        {
            HttpResponseMessage response;
            try
            {
                response = await _httpClient.PostAsJsonAsync(_pushUrl, payload);
            }
            catch (Exception ex)
            {
                lastError = ex; // сетевая ошибка/таймаут — попробуем ещё раз
                transientAttempts++;
                if (transientAttempts >= MaxAttempts)
                    throw lastError;

                await Task.Delay(delay);
                delay = NextRetryDelay(delay);
                continue;
            }

            TimeSpan? retryAfter = null;
            using (response)
            {
                if (response.IsSuccessStatusCode)
                    return;

                var responseBody = await response.Content.ReadAsStringAsync();
                var errorBody = Truncate(responseBody);
                var statusCode = (int)response.StatusCode;

                // Эти отказы постоянные: повтор не поможет, поэтому вызывающий код
                // может пропустить такой пакет и продолжить обработку файла.
                if (statusCode == 400 &&
                    (responseBody.Contains("too far behind", StringComparison.OrdinalIgnoreCase) ||
                     responseBody.Contains("timestamp too old", StringComparison.OrdinalIgnoreCase)))
                {
                    throw new LokiEntriesTooOldException(errorBody);
                }

                var error = new Exception($"Loki push failed: {statusCode} {errorBody}");

                if (statusCode == 429)
                {
                    rateLimitAttempts++;
                    if (rateLimitAttempts >= MaxRateLimitAttempts)
                        throw error;

                    retryAfter = GetRetryAfter(response);
                    lastError = error;
                }
                else
                {
                    // Прочие ошибки клиента (например, некорректный payload) повторной
                    // отправкой не лечатся.
                    if (statusCode is >= 400 and < 500)
                        throw error;

                    lastError = error;
                    transientAttempts++;
                    if (transientAttempts >= MaxAttempts)
                        throw error;
                }
            }

            var wait = retryAfter ?? delay;
            await Task.Delay(wait);
            delay = NextRetryDelay(delay);
        }

        throw lastError ?? new Exception("Loki push failed after retries");
    }

    private static TimeSpan NextRetryDelay(TimeSpan delay) =>
        TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, MaxRetryDelay.TotalMilliseconds));

    private static TimeSpan? GetRetryAfter(HttpResponseMessage response)
    {
        var retryAfter = response.Headers.RetryAfter;
        if (retryAfter is null)
            return null;

        var delay = retryAfter.Delta;
        if (delay is null && retryAfter.Date is { } retryAt)
            delay = retryAt - DateTimeOffset.UtcNow;
        if (delay is null)
            return null;

        if (delay.Value < TimeSpan.Zero)
            return TimeSpan.Zero;

        return delay.Value > MaxRetryDelay ? MaxRetryDelay : delay.Value;
    }

    private static string Truncate(string value) =>
        value.Length <= MaxErrorBodyLength
            ? value
            : value[..MaxErrorBodyLength] + "...";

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
