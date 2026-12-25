using LogNormalizer;

if (args.Length != 2)
{
    Console.WriteLine("Usage: dotnet run <logs_root_dir> <loki_base_url>");
    Console.WriteLine("Example: dotnet run /home/admin/logs http://localhost:3100");
    return;
}

var rootPath = args[0];
var lokiUrl = args[1];

if (!Directory.Exists(rootPath))
{
    Console.WriteLine("Папка не найдена: " + rootPath);
    return;
}

var statePath = Path.Combine(rootPath, ".lognormalizer-state.json");
var stateStore = new StateStore(statePath);
var discoveredFiles = LogFileDiscovery.Discover(rootPath);
Console.WriteLine("Найдено файлов для обработки: " + discoveredFiles.Count);

var pusher = new LokiPusher(lokiUrl);
const int maxBatchRecords = 200;
const int maxBatchBytes = 1024 * 1024;

long totalRecords = 0;
long totalDropped = 0;

foreach (var file in discoveredFiles)
{
    try
    {
        var result = file.IsCompressed
            ? await ProcessCompressedFile(file)
            : await ProcessPlainFile(file);

        totalRecords += result.Sent;
        totalDropped += result.Dropped;
    }
    catch (Exception ex)
    {
        Console.WriteLine("Ошибка при обработке " + file.FilePath + ": " + ex);
    }
}

Console.WriteLine();
Console.WriteLine("Готово. Отправлено новых записей: " + totalRecords +
    "; окончательно отклонено Loki: " + totalDropped);

async Task<(long Sent, long Dropped)> ProcessCompressedFile(DiscoveredLogFile file)
{
    var currentSize = new FileInfo(file.FilePath).Length;
    var state = stateStore.GetState(file.FilePath);
    if (state.Offset == currentSize)
        return (0, 0);

    var alreadyProcessed = state.ProcessedRecords;
    long sent = 0;
    long dropped = 0;

    Console.WriteLine("  Архив: " + file.FilePath +
        "; продолжение с записи " + alreadyProcessed);

    async Task OnBatch(IReadOnlyList<LogRecord> batch)
    {
        var rejected = await pusher.PushAsync(batch);
        dropped += rejected;
        sent += batch.Count - rejected;

        var last = batch[^1];
        stateStore.SetProgress(file.FilePath, 0, processedRecords: last.RecordIndex);
        stateStore.Save();
    }

    var result = await LogParser.ParseCompressedFileAsync(
        file.FilePath, file.Company, file.LogDate, alreadyProcessed,
        maxBatchRecords, maxBatchBytes, OnBatch);

    stateStore.SetProgress(file.FilePath, currentSize,
        processedRecords: 0);
    stateStore.Save();

    Console.WriteLine("  Архив обработан: " + result.TotalRecords +
        " записей; отправлено в этом запуске: " + sent +
        "; пропущено как слишком старые: " + dropped);
    return (sent, dropped);
}

async Task<(long Sent, long Dropped)> ProcessPlainFile(DiscoveredLogFile file)
{
    var currentSize = new FileInfo(file.FilePath).Length;
    var startOffset = stateStore.GetOffset(file.FilePath);
    var wasReset = currentSize < startOffset;
    if (wasReset)
        startOffset = 0;

    var startDate = file.IsActive && !wasReset
        ? stateStore.GetLastDate(file.FilePath) ?? file.LogDate
        : file.LogDate;

    TimeSpan? startTimeOfDay = null;
    if (file.IsActive && !wasReset)
    {
        var savedTime = stateStore.GetLastTimeOfDay(file.FilePath);
        if (savedTime is not null && TimeSpan.TryParse(savedTime, out var parsed))
            startTimeOfDay = parsed;
    }

    long sent = 0;
    long dropped = 0;

    async Task OnBatch(IReadOnlyList<LogRecord> batch)
    {
        var rejected = await pusher.PushAsync(batch);
        dropped += rejected;
        sent += batch.Count - rejected;

        var last = batch[^1];
        stateStore.SetProgress(file.FilePath, last.CheckpointOffset,
            file.IsActive ? last.RecordDate : null,
            file.IsActive ? last.RecordTimeOfDay : null);
        stateStore.Save();
    }

    var result = await LogParser.ParsePlainFileAsync(
        file.FilePath, file.Company, startDate, startOffset, startTimeOfDay,
        acceptFinalUnterminatedLine: !file.IsActive,
        maxBatchRecords, maxBatchBytes, OnBatch);

    // Продвигаем позицию до последней полной строки, включая строки до первой записи.
    // При активном файле незавершённая последняя строка остаётся на повторное чтение.
    stateStore.SetProgress(file.FilePath, result.FinalOffset,
        file.IsActive ? result.FinalDate : null,
        file.IsActive ? result.FinalTimeOfDay?.ToString() : null);
    stateStore.Save();

    if (sent > 0 || dropped > 0)
        Console.WriteLine("  " + file.FilePath + ": отправлено " + sent +
            ", пропущено как слишком старые " + dropped);
    return (sent, dropped);
}