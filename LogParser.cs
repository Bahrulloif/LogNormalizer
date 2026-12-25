using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using SharpCompress.Compressors;
using SharpCompress.Compressors.BZip2;

namespace LogNormalizer;

public sealed record ParserResult(long FinalOffset, string FinalDate, TimeSpan? FinalTimeOfDay, long TotalRecords);

public static class LogParser
{
    private static readonly Regex LinePattern = new(
        @"^(?<time>\d{2}:\d{2}:\d{2},\d{3})\s+(?<level>\S+)\s+(?<thread>.*?)\s+" +
        @"(?<logger>[\w\-]+(?::\w+:\d+)?)\s+-\s+(?<message>.*)$",
        RegexOptions.Compiled);

    private static readonly TimeSpan RolloverThreshold = TimeSpan.FromHours(6);
    private const int MaxLineBytes = 256 * 1024;
    private const int MaxMessageBytes = 180 * 1024;
    private const string TruncatedMarker = "\n...[MESSAGE TRUNCATED: Loki entry size safety limit]";

    public static async Task<ParserResult> ParsePlainFileAsync(
        string filePath,
        string company,
        string startDate,
        long startOffset,
        TimeSpan? startTimeOfDay,
        bool acceptFinalUnterminatedLine,
        int maxBatchRecords,
        int maxBatchBytes,
        Func<IReadOnlyList<LogRecord>, Task> onBatch)
    {
        await using var stream = new FileStream(
            filePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite,
            bufferSize: 64 * 1024, options: FileOptions.SequentialScan);

        if (startOffset > stream.Length)
            startOffset = 0;
        stream.Seek(startOffset, SeekOrigin.Begin);

        var reader = new BoundedLineReader(stream, startOffset);
        var accumulator = new LineAccumulator(company, startDate, startTimeOfDay, filePath);
        var batch = new BatchAccumulator(maxBatchRecords, maxBatchBytes, onBatch);
        var lastCompleteOffset = startOffset;
        long totalRecords = 0;

        LineData? line;
        while ((line = reader.ReadLine()) is not null)
        {
            if (!line.IsComplete && !acceptFinalUnterminatedLine)
                break;

            if (line.IsComplete)
                lastCompleteOffset = line.EndOffset;
            else
                lastCompleteOffset = line.EndOffset;

            var record = accumulator.Accept(line.Text, line.StartOffset, line.WasTruncated);
            if (record is not null)
            {
                totalRecords++;
                await batch.AddAsync(record);
            }
        }

        // Для активного файла нельзя завершать последнюю запись на EOF: следующие
        // строки могут быть продолжением многострочного сообщения. Оставляем offset
        // на начале этой записи и дочитываем её при следующем запуске.
        if (acceptFinalUnterminatedLine)
        {
            var finalRecord = accumulator.Flush(lastCompleteOffset);
            if (finalRecord is not null)
            {
                totalRecords++;
                await batch.AddAsync(finalRecord);
            }
        }

        await batch.FlushAsync();
        var finalOffset = !acceptFinalUnterminatedLine && accumulator.HasPending
            ? accumulator.PendingStartOffset
            : lastCompleteOffset;
        return new ParserResult(finalOffset, accumulator.CurrentDate, accumulator.LastTimeOfDay, totalRecords);
    }

    public static async Task<ParserResult> ParseCompressedFileAsync(
        string filePath,
        string company,
        string logDate,
        long alreadyProcessedRecords,
        int maxBatchRecords,
        int maxBatchBytes,
        Func<IReadOnlyList<LogRecord>, Task> onBatch)
    {
        await using var fileStream = new FileStream(
            filePath, FileMode.Open, FileAccess.Read, FileShare.Read,
            bufferSize: 64 * 1024, options: FileOptions.SequentialScan);
        await using var bzip2Stream = BZip2Stream.Create(fileStream, CompressionMode.Decompress, true);
        var reader = new BoundedLineReader(bzip2Stream, 0);
        var accumulator = new LineAccumulator(company, logDate, null, filePath);
        var batch = new BatchAccumulator(maxBatchRecords, maxBatchBytes, onBatch);
        long totalRecords = 0;
        long recordIndex = 0;
        long lastCompleteOffset = 0;

        LineData? line;
        while ((line = reader.ReadLine()) is not null)
        {
            // Архив неизменяемый: последняя строка без LF тоже является полноценной.
            lastCompleteOffset = line.EndOffset;
            var record = accumulator.Accept(line.Text, line.StartOffset, line.WasTruncated);
            if (record is not null)
            {
                recordIndex++;
                totalRecords++;
                record.RecordIndex = recordIndex;
                if (recordIndex > alreadyProcessedRecords)
                    await batch.AddAsync(record);
            }
        }

        var finalRecord = accumulator.Flush(lastCompleteOffset);
        if (finalRecord is not null)
        {
            recordIndex++;
            totalRecords++;
            finalRecord.RecordIndex = recordIndex;
            if (recordIndex > alreadyProcessedRecords)
                await batch.AddAsync(finalRecord);
        }

        await batch.FlushAsync();
        return new ParserResult(0, accumulator.CurrentDate, accumulator.LastTimeOfDay, totalRecords);
    }

    private sealed class BatchAccumulator
    {
        private readonly int _maxRecords;
        private readonly int _maxBytes;
        private readonly Func<IReadOnlyList<LogRecord>, Task> _onBatch;
        private readonly List<LogRecord> _records = new();
        private int _estimatedBytes;

        public BatchAccumulator(int maxRecords, int maxBytes, Func<IReadOnlyList<LogRecord>, Task> onBatch)
        {
            _maxRecords = Math.Max(1, maxRecords);
            _maxBytes = Math.Max(64 * 1024, maxBytes);
            _onBatch = onBatch;
        }

        public async Task AddAsync(LogRecord record)
        {
            var size = EstimateSize(record);
            if (_records.Count > 0 &&
                (_records.Count >= _maxRecords || _estimatedBytes + size > _maxBytes))
                await FlushAsync();

            _records.Add(record);
            _estimatedBytes += size;

            if (_records.Count >= _maxRecords || _estimatedBytes >= _maxBytes)
                await FlushAsync();
        }

        public async Task FlushAsync()
        {
            if (_records.Count == 0)
                return;

            // Callback обязан завершиться до очистки: при ошибке парсер прекращает работу,
            // а последний подтверждённый checkpoint остаётся в StateStore.
            await _onBatch(_records);
            _records.Clear();
            _estimatedBytes = 0;
        }

        private static int EstimateSize(LogRecord record) =>
            Encoding.UTF8.GetByteCount(record.Message) +
            Encoding.UTF8.GetByteCount(record.Thread) +
            Encoding.UTF8.GetByteCount(record.Logger) +
            Encoding.UTF8.GetByteCount(record.SourceFile) + 512;
    }

    private sealed class LineAccumulator
    {
        private readonly string _company;
        private readonly string _filePath;
        private string? _pendingLine;
        private string _pendingDate = "";
        private string _pendingTime = "";
        private string _pendingMessage = "";
        private long _pendingStartOffset;

        public bool HasPending => _pendingLine is not null;
        public long PendingStartOffset => _pendingStartOffset;
        private readonly StringBuilder _extraLines = new();
        private int _messageBytes;
        private bool _messageTruncated;
        private long _recordIndex;

        public string CurrentDate { get; private set; }
        public TimeSpan? LastTimeOfDay { get; private set; }

        public LineAccumulator(string company, string startDate, TimeSpan? startTimeOfDay, string filePath)
        {
            _company = company;
            _filePath = filePath;
            CurrentDate = startDate;
            LastTimeOfDay = startTimeOfDay;
        }

        public LogRecord? Accept(string rawLine, long lineStartOffset, bool lineWasTruncated)
        {
            var match = LinePattern.Match(rawLine);
            if (match.Success)
            {
                var timeOfDay = TimeSpan.Parse(
                    match.Groups["time"].Value.Replace(',', '.'),
                    CultureInfo.InvariantCulture);

                if (LastTimeOfDay is not null && LastTimeOfDay.Value - timeOfDay > RolloverThreshold)
                {
                    CurrentDate = DateOnly.ParseExact(CurrentDate, "yyyy-MM-dd", CultureInfo.InvariantCulture)
                        .AddDays(1)
                        .ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
                }

                LastTimeOfDay = timeOfDay;
                var completed = Flush(lineStartOffset);

                _pendingLine = rawLine;
                _pendingDate = CurrentDate;
                _pendingTime = timeOfDay.ToString();
                _pendingStartOffset = lineStartOffset;
                _extraLines.Clear();

                _pendingMessage = match.Groups["message"].Value;
                _messageBytes = Encoding.UTF8.GetByteCount(_pendingMessage);
                _messageTruncated = lineWasTruncated || _messageBytes > MaxMessageBytes;
                if (_messageBytes > MaxMessageBytes)
                {
                    _pendingMessage = Utf8Prefix(_pendingMessage, MaxMessageBytes);
                    _messageBytes = Encoding.UTF8.GetByteCount(_pendingMessage);
                }

                return completed;
            }

            if (_pendingLine is not null)
                AppendExtraLine(rawLine);

            return null;
        }

        public LogRecord? Flush(long endOffset)
        {
            if (_pendingLine is null)
                return null;

            var match = LinePattern.Match(_pendingLine);
            var message = _pendingMessage;
            if (_extraLines.Length > 0)
                message += "\n" + _extraLines;

            if (_messageTruncated)
                message += TruncatedMarker;

            var loggerRaw = match.Groups["logger"].Value;
            var record = new LogRecord
            {
                Timestamp = _pendingDate + "T" + _pendingTime.Replace(',', '.'),
                Company = _company,
                Level = match.Groups["level"].Value.Trim().ToUpperInvariant(),
                Thread = Utf8Prefix(match.Groups["thread"].Value, 4096),
                Logger = Utf8Prefix(loggerRaw.Split(':')[0], 4096),
                Message = message,
                SourceFile = Utf8Prefix(Path.GetFileName(_filePath), 4096),
                CheckpointOffset = endOffset,
                RecordDate = _pendingDate,
                RecordTimeOfDay = _pendingTime,
                RecordIndex = ++_recordIndex
            };

            if (_messageTruncated)
                Console.WriteLine("  Предупреждение: сообщение в " + _filePath +
                    " превышает безопасный размер; хвост сообщения сокращён перед отправкой в Loki.");

            _pendingLine = null;
            _pendingMessage = "";
            _extraLines.Clear();
            return record;
        }

        private void AppendExtraLine(string line)
        {
            if (_messageTruncated)
                return;

            var addition = "\n" + line;
            var bytes = Encoding.UTF8.GetByteCount(addition);
            var remaining = MaxMessageBytes - _messageBytes;

            if (bytes <= remaining)
            {
                _extraLines.Append(addition);
                _messageBytes += bytes;
                return;
            }

            if (remaining > 0)
            {
                var prefix = Utf8Prefix(addition, remaining);
                _extraLines.Append(prefix);
                _messageBytes += Encoding.UTF8.GetByteCount(prefix);
            }

            _messageTruncated = true;
        }

        private static string Utf8Prefix(string value, int maxBytes)
        {
            var low = 0;
            var high = value.Length;
            while (low < high)
            {
                var mid = (low + high + 1) / 2;
                if (mid < value.Length && mid > 0 && char.IsHighSurrogate(value[mid - 1]))
                    mid--;
                if (Encoding.UTF8.GetByteCount(value.AsSpan(0, mid)) <= maxBytes)
                    low = mid;
                else
                    high = mid - 1;
            }

            if (low < value.Length && low > 0 && char.IsHighSurrogate(value[low - 1]))
                low--;
            return value[..low];
        }
    }

    private sealed record LineData(string Text, long StartOffset, long EndOffset, bool IsComplete, bool WasTruncated);

    private sealed class BoundedLineReader
    {
        private readonly Stream _stream;
        private readonly byte[] _buffer = new byte[64 * 1024];
        private int _bufferPosition;
        private int _bufferLength;
        private long _offset;
        private bool _warnedAboutLongLine;

        public BoundedLineReader(Stream stream, long initialOffset)
        {
            _stream = stream;
            _offset = initialOffset;
        }

        public LineData? ReadLine()
        {
            var start = _offset;
            var bytes = new List<byte>(1024);
            var truncated = false;
            var sawAny = false;

            while (true)
            {
                if (_bufferPosition >= _bufferLength)
                {
                    _bufferLength = _stream.Read(_buffer, 0, _buffer.Length);
                    _bufferPosition = 0;
                    if (_bufferLength == 0)
                    {
                        if (!sawAny)
                            return null;

                        return new LineData(Decode(bytes, truncated), start, _offset,
                            IsComplete: false, WasTruncated: truncated);
                    }
                }

                var value = _buffer[_bufferPosition++];
                _offset++;
                sawAny = true;

                if (value == (byte)'\n')
                    return new LineData(Decode(bytes, truncated), start, _offset,
                        IsComplete: true, WasTruncated: truncated);

                if (bytes.Count < MaxLineBytes)
                    bytes.Add(value);
                else
                {
                    truncated = true;
                    if (!_warnedAboutLongLine)
                    {
                        Console.WriteLine("  Предупреждение: обнаружена строка длиннее " +
                            MaxLineBytes + " байт; её хвост будет отброшен.");
                        _warnedAboutLongLine = true;
                    }
                }
            }
        }

        private static string Decode(List<byte> bytes, bool truncated)
        {
            var length = bytes.Count;
            if (length > 0 && bytes[length - 1] == (byte)'\r')
                length--;

            var text = Encoding.UTF8.GetString(bytes.ToArray(), 0, length);
            return truncated ? text + " [LINE TRUNCATED]" : text;
        }
    }
}