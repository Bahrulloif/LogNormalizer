using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LogNormalizer;

public class LokiPusher
{
    private const int MaxAttempts = 6;
    private const int MaxPayloadBytes = 1024 * 1024;
    private static readonly TimeSpan InitialRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);
    private static readonly JsonSerializerOptions PayloadJsonOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    private readonly HttpClient _httpClient;
    private readonly string _pushUrl;

    public LokiPusher(string lokiBaseUrl)
    {
        if (!Uri.TryCreate(lokiBaseUrl, UriKind.Absolute, out var baseUri))
            throw new ArgumentException("Некорректный Loki URL: " + lokiBaseUrl, nameof(lokiBaseUrl));

        _httpClient = new HttpClient { Timeout = TimeSpan.FromSeconds(45) };
        _pushUrl = new Uri(baseUri, "/loki/api/v1/push").ToString();
    }

    // Возвращает число записей, окончательно отклонённых Loki как слишком старые.
    // Остальные ошибки пробрасываются: checkpoint для такого batch не продвигается.
    public async Task<int> PushAsync(IReadOnlyList<LogRecord> records)
    {
        if (records.Count == 0)
            return 0;

        // Перед рекурсивным делением сохраняем хронологический порядок внутри всех
        // stream: иначе после отправки первой половины вторая может оказаться старее.
        var orderedRecords = records.OrderBy(r => r.Timestamp, StringComparer.Ordinal).ToList();

        try
        {
            await PushWithRetryAsync(orderedRecords);
            return 0;
        }
        catch (LokiPayloadTooLargeException) when (orderedRecords.Count > 1)
        {
            var middle = orderedRecords.Count / 2;
            var leftDropped = await PushAsync(orderedRecords.Take(middle).ToList());
            var rightDropped = await PushAsync(orderedRecords.Skip(middle).ToList());
            return leftDropped + rightDropped;
        }
        catch (LokiEntriesTooOldException) when (orderedRecords.Count > 1)
        {
            // Loki отклоняет весь HTTP batch, если в нём есть одна запись слишком далеко
            // позади. Делим batch, чтобы сохранить пригодные записи и изолировать отказ.
            var middle = orderedRecords.Count / 2;
            var droppedLeft = await PushAsync(orderedRecords.Take(middle).ToList());
            var droppedRight = await PushAsync(orderedRecords.Skip(middle).ToList());
            return droppedLeft + droppedRight;
        }
        catch (LokiEntriesTooOldException)
        {
            Console.WriteLine("  Одна запись отклонена Loki как слишком старая: " +
                records[0].SourceFile + " / " + records[0].Timestamp);
            return 1;
        }
    }

    private async Task PushWithRetryAsync(IReadOnlyList<LogRecord> records)
    {
        var payload = BuildPayload(records);
        // Не экранируем кириллицу как \\uXXXX: Loki ограничивает размер уже
        // сформированной строки, а двойное экранирование сильно раздувает payload.
        var payloadBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload, PayloadJsonOptions));
        if (payloadBytes.Length > MaxPayloadBytes)
            throw new LokiPayloadTooLargeException(
                "Serialized Loki batch is " + payloadBytes.Length + " bytes; limit is " + MaxPayloadBytes + ".");
        var delay = InitialRetryDelay;
        Exception? lastError = null;

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            using var content = new ByteArrayContent(payloadBytes);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

            try
            {
                using var response = await _httpClient.PostAsync(_pushUrl, content);
                if (response.IsSuccessStatusCode)
                {
                    // Ограничиваем скорость ниже лимита Loki на один stream (3 MB/s).
                    // Batch в программе ограничен примерно 1 MiB; небольшая пауза между
                    // успешными запросами предотвращает серию мгновенных push-запросов.
                    var pacingDelayMs = Math.Max(100, (int)Math.Ceiling(
                        payloadBytes.Length * 1000d / (2.5 * 1024 * 1024)));
                    await Task.Delay(pacingDelayMs);
                    return;
                }

                var errorBody = await response.Content.ReadAsStringAsync();
                if ((int)response.StatusCode == 400 &&
                    (errorBody.Contains("too far behind", StringComparison.OrdinalIgnoreCase) ||
                     errorBody.Contains("timestamp too old", StringComparison.OrdinalIgnoreCase) ||
                     errorBody.Contains("too old", StringComparison.OrdinalIgnoreCase)))
                    throw new LokiEntriesTooOldException(errorBody);

                var error = new Exception("Loki push failed: " +
                    (int)response.StatusCode + " " + errorBody);

                if ((int)response.StatusCode is >= 400 and < 500 &&
                    response.StatusCode != (HttpStatusCode)429)
                    throw error;

                lastError = error;

                if (attempt < MaxAttempts)
                {
                    var retryAfter = response.Headers.RetryAfter?.Delta;
                    if (retryAfter is null && response.Headers.RetryAfter?.Date is DateTimeOffset retryDate)
                        retryAfter = retryDate - DateTimeOffset.UtcNow;

                    var wait = retryAfter is not null && retryAfter > TimeSpan.Zero
                        ? retryAfter.Value
                        : delay;
                    await Task.Delay(wait > MaxRetryDelay ? MaxRetryDelay : wait);
                }
            }
            catch (LokiEntriesTooOldException)
            {
                throw;
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
            {
                lastError = ex;
                if (attempt < MaxAttempts)
                    await Task.Delay(delay);
            }

            if (attempt < MaxAttempts && delay < MaxRetryDelay)
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, MaxRetryDelay.TotalMilliseconds));
        }

        throw lastError ?? new Exception("Loki push failed after retries");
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
                    .OrderBy(r => r.Timestamp, StringComparer.Ordinal)
                    .Select(r => new[]
                    {
                        ToUnixNanoseconds(r.Timestamp),
                        SerializeEntry(r)
                    })
                    .ToList()
            })
            .ToList();

        return new LokiPushRequest { Streams = streams };
    }

    private static string SerializeEntry(LogRecord record)
    {
        const int maxLokiLineBytes = 240 * 1024;
        const string marker = "\n...[MESSAGE TRUNCATED: serialized Loki line size limit]";

        string Serialize(string message) => JsonSerializer.Serialize(new
        {
            thread = record.Thread,
            logger = record.Logger,
            message,
            source_file = record.SourceFile
        }, PayloadJsonOptions);

        var full = Serialize(record.Message);
        if (Encoding.UTF8.GetByteCount(full) <= maxLokiLineBytes)
            return full;

        // Жёсткая проверка именно сериализованной строки: управляющие символы могут
        // расширяться при JSON-кодировании даже после ограничения исходного текста.
        var low = 0;
        var high = record.Message.Length;
        while (low < high)
        {
            var mid = (low + high + 1) / 2;
            var candidate = Serialize(record.Message[..mid] + marker);
            if (Encoding.UTF8.GetByteCount(candidate) <= maxLokiLineBytes)
                low = mid;
            else
                high = mid - 1;
        }

        if (low < record.Message.Length && low > 0 &&
            char.IsHighSurrogate(record.Message[low - 1]))
            low--;

        return Serialize(record.Message[..low] + marker);
    }

    private static string ToUnixNanoseconds(string isoTimestamp)
    {
        var dateTime = DateTime.Parse(isoTimestamp, CultureInfo.InvariantCulture, DateTimeStyles.None);
        var offsetTime = new DateTimeOffset(dateTime, LogTimeZone.Offset);
        return (offsetTime.ToUnixTimeMilliseconds() * 1_000_000L).ToString(CultureInfo.InvariantCulture);
    }
}

public sealed class LokiEntriesTooOldException(string message) : Exception(message);
public sealed class LokiPayloadTooLargeException(string message) : Exception(message);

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