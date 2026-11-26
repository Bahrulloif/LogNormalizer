using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using SharpCompress.Compressors;
using SharpCompress.Compressors.BZip2;

namespace LogNormalizer;

public static class LogParser
{
    private static readonly Regex LinePattern = new(
        @"^(?<time>\d{2}:\d{2}:\d{2},\d{3})\s+(?<level>\S+)\s+(?<thread>.*?)\s+" +
        @"(?<logger>[\w\-]+(?::\w+:\d+)?)\s+-\s+(?<message>.*)$",
        RegexOptions.Compiled);

    private const int ChunkSize = 4 * 1024 * 1024;

    // Строки лога содержат только время суток, без даты. Для "живых" .log-файлов дата
    // берётся из состояния/момента запуска и дальше уточняется по ходу разбора: если новое
    // время суток оказывается заметно (>6ч) меньше предыдущего, значит, наступила полночь
    // и дата сдвигается на день вперёд. Порог в 6 часов защищает от ложных срабатываний
    // из-за небольшого дребезга времени между потоками (несколько мс/сек).
    private static readonly TimeSpan RolloverThreshold = TimeSpan.FromHours(6);

    public static (List<LogRecord> Records, long NewOffset, string FinalDate, TimeSpan? FinalTimeOfDay) ParseFile(
        string filePath, string company, string startDate, long startOffset, TimeSpan? startTimeOfDay)
    {
        var accumulator = new LineAccumulator(company, startDate, startTimeOfDay, filePath);

        using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);

        if (startOffset > stream.Length)
        {
            startOffset = 0;
        }

        stream.Seek(startOffset, SeekOrigin.Begin);

        var currentOffset = startOffset;
        var leftover = Array.Empty<byte>();
        var buffer = new byte[ChunkSize];

        int bytesRead;
        while ((bytesRead = stream.Read(buffer, 0, buffer.Length)) > 0)
        {
            var combined = new byte[leftover.Length + bytesRead];
            Array.Copy(leftover, combined, leftover.Length);
            Array.Copy(buffer, 0, combined, leftover.Length, bytesRead);

            var lastNewlineIndex = Array.LastIndexOf(combined, (byte)'\n');
            if (lastNewlineIndex < 0)
            {
                leftover = combined;
                continue;
            }

            var completeLength = lastNewlineIndex + 1;
            var completeText = Encoding.UTF8.GetString(combined, 0, completeLength);
            currentOffset += completeLength;

            var remainderLength = combined.Length - completeLength;
            leftover = new byte[remainderLength];
            Array.Copy(combined, completeLength, leftover, 0, remainderLength);

            // completeText всегда заканчивается на '\n', поэтому последний элемент Split
            // гарантированно пустой и не является настоящей строкой — его пропускаем.
            // Остальные пустые строки не отбрасываем безусловно: если они попадают внутрь
            // многострочного сообщения (например, стек-трейса), Accept() сохранит их как есть,
            // а до первой найденной записи — просто проигнорирует.
            var lines = completeText.Split('\n');
            for (var i = 0; i < lines.Length - 1; i++)
            {
                accumulator.Accept(lines[i].TrimEnd('\r'));
            }
        }

        accumulator.Flush();

        return (accumulator.Records, currentOffset, accumulator.CurrentDate, accumulator.LastTimeOfDay);
    }

    public static List<LogRecord> ParseCompressedFile(string filePath, string company, string logDate)
    {
        var accumulator = new LineAccumulator(company, logDate, startTimeOfDay: null, filePath);

        using var fileStream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);
        using var bzip2Stream = BZip2Stream.Create(fileStream, CompressionMode.Decompress, true);
        using var reader = new StreamReader(bzip2Stream, Encoding.UTF8);

        string? rawLine;
        while ((rawLine = reader.ReadLine()) != null)
        {
            accumulator.Accept(rawLine);
        }

        accumulator.Flush();

        return accumulator.Records;
    }

    private static LogRecord? BuildRecord(string line, List<string> extraLines, string company, string logDate, string filePath)
    {
        var match = LinePattern.Match(line);
        if (!match.Success) return null;

        var message = match.Groups["message"].Value;
        if (extraLines.Count > 0)
            message = message + "\n" + string.Join("\n", extraLines);

        var loggerRaw = match.Groups["logger"].Value;
        var loggerCompany = loggerRaw.Split(':')[0];

        var time = match.Groups["time"].Value.Replace(',', '.');
        var timestamp = $"{logDate}T{time}";

        return new LogRecord
        {
            Timestamp = timestamp,
            Company = company,
            Level = match.Groups["level"].Value.Trim().ToUpperInvariant(),
            Thread = match.Groups["thread"].Value,
            Logger = loggerCompany,
            Message = message,
            SourceFile = Path.GetFileName(filePath)
        };
    }

    // Общий конечный автомат разбора строк: используется и для обычных, и для .bz2-файлов,
    // чтобы логика склейки многострочных сообщений и определения даты не дублировалась.
    private sealed class LineAccumulator
    {
        private readonly string _company;
        private readonly string _filePath;

        private string? _pendingLine;
        private string _pendingDate;
        private List<string> _extraLines = new();
        private TimeSpan? _lastTimeOfDay;

        public string CurrentDate { get; private set; }
        public TimeSpan? LastTimeOfDay => _lastTimeOfDay;
        public List<LogRecord> Records { get; } = new();

        public LineAccumulator(string company, string startDate, TimeSpan? startTimeOfDay, string filePath)
        {
            _company = company;
            _filePath = filePath;
            CurrentDate = startDate;
            _pendingDate = startDate;
            _lastTimeOfDay = startTimeOfDay;
        }

        public void Accept(string rawLine)
        {
            var match = LinePattern.Match(rawLine);
            if (match.Success)
            {
                var timeOfDay = TimeSpan.Parse(match.Groups["time"].Value.Replace(',', '.'), CultureInfo.InvariantCulture);

                if (_lastTimeOfDay is not null && _lastTimeOfDay.Value - timeOfDay > RolloverThreshold)
                {
                    CurrentDate = DateOnly.ParseExact(CurrentDate, "yyyy-MM-dd", CultureInfo.InvariantCulture)
                        .AddDays(1)
                        .ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
                }
                _lastTimeOfDay = timeOfDay;

                FlushPending();

                _pendingLine = rawLine;
                _pendingDate = CurrentDate;
                _extraLines = new List<string>();
            }
            else if (_pendingLine is not null)
            {
                _extraLines.Add(rawLine);
            }
        }

        public void Flush()
        {
            FlushPending();
        }

        private void FlushPending()
        {
            if (_pendingLine is null) return;

            var record = BuildRecord(_pendingLine, _extraLines, _company, _pendingDate, _filePath);
            if (record is not null) Records.Add(record);

            _pendingLine = null;
        }
    }
}
