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
    Console.WriteLine($"Папка не найдена: {rootPath}");
    return;
}

var statePath = Path.Combine(rootPath, ".lognormalizer-state.json");
var stateStore = new StateStore(statePath);

// Discover уже возвращает файлы, отсортированные по компании и дате — это важно:
// Loki отклоняет "запоздавшие" (out-of-order) записи в рамках одного стрима.
var discoveredFiles = LogFileDiscovery.Discover(rootPath);
Console.WriteLine($"Найдено файлов для обработки: {discoveredFiles.Count}");

var pusher = new LokiPusher(lokiUrl);
const int batchSize = 1000;

// Пакет из 1000 строк весит около 0,8 МБ, а лимит Loki на приём около 4 МБ/сек,
// поэтому пауза в 250 мс держит скорость ниже лимита и убирает ошибки 429.
var pauseBetweenBatches = TimeSpan.FromMilliseconds(250);

var totalRecords = 0;

foreach (var file in discoveredFiles)
{
    try
    {
        totalRecords += file.IsCompressed
            ? await ProcessCompressedFile(file)
            : await ProcessPlainFile(file);
    }
    catch (Exception ex)
    {
        // Не даём одному повреждённому/недоступному файлу уронить весь прогон —
        // состояние по уже обработанным файлам к этому моменту уже сохранено на диск.
        Console.WriteLine($"Неожиданная ошибка при обработке {file.FilePath}: {ex.Message}");
    }
}

Console.WriteLine();
Console.WriteLine($"Готово. Всего новых записей: {totalRecords}");

async Task<int> ProcessCompressedFile(DiscoveredLogFile file)
{
    var doneOffset = stateStore.GetOffset(file.FilePath);
    var currentSize = new FileInfo(file.FilePath).Length;

    if (doneOffset == currentSize)
    {
        return 0;
    }

    List<LogRecord> compressedRecords;
    try
    {
        compressedRecords = LogParser.ParseCompressedFile(file.FilePath, file.Company, file.LogDate);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Не удалось распаковать архив {file.FilePath}: {ex.Message}");
        return 0;
    }

    Console.WriteLine($"  {file.FilePath} ({file.Company}, {file.LogDate}, архив): {compressedRecords.Count} записей");

    var (completed, dropped) = await PushInBatches(compressedRecords);
    if (!completed)
    {
        Console.WriteLine($"  Не все записи из {file.FilePath} отправлены — состояние не обновляю, повтор при следующем запуске");
        return 0;
    }

    stateStore.SetProgress(file.FilePath, currentSize);
    stateStore.Save();
    return compressedRecords.Count - dropped;
}

async Task<int> ProcessPlainFile(DiscoveredLogFile file)
{
    var startOffset = stateStore.GetOffset(file.FilePath);
    var currentSize = new FileInfo(file.FilePath).Length;

    // Файл мог быть пересоздан/обрезан приложением между запусками (например, после
    // рестарта сервиса) — тогда старый офсет и унаследованная дата больше не относятся
    // к текущему содержимому: читаем заново и берём свежую дату вместо старой.
    var wasReset = currentSize < startOffset;
    if (wasReset)
    {
        startOffset = 0;
    }

    // Для "живого" .log-файла дата не известна из имени файла — если уже обрабатывали
    // этот файл раньше (и он не был пересоздан), продолжаем с той даты и того времени,
    // на которых остановились, а не заново берём "сегодня". Время последней строки
    // обязательно нужно для определения перехода через полночь, если этот переход
    // пришёлся ровно на границу между двумя запусками cron (см. LineAccumulator).
    var startDate = file.IsActive && !wasReset
        ? stateStore.GetLastDate(file.FilePath) ?? file.LogDate
        : file.LogDate;
    TimeSpan? startTimeOfDay = null;
    if (file.IsActive && !wasReset)
    {
        var savedTime = stateStore.GetLastTimeOfDay(file.FilePath);
        if (savedTime is not null) startTimeOfDay = TimeSpan.Parse(savedTime);
    }
    var (records, newOffset, finalDate, finalTimeOfDay) =
        LogParser.ParseFile(file.FilePath, file.Company, startDate, startOffset, startTimeOfDay);
    var finalTimeOfDayStr = finalTimeOfDay?.ToString();

    if (records.Count == 0)
    {
        stateStore.SetProgress(file.FilePath, newOffset, file.IsActive ? finalDate : null, file.IsActive ? finalTimeOfDayStr : null);
        stateStore.Save();
        return 0;
    }

    Console.WriteLine($"  {file.FilePath} ({file.Company}, {startDate}): {records.Count} новых записей");

    var (completed, dropped) = await PushInBatches(records);
    if (!completed)
    {
        Console.WriteLine($"  Не все записи из {file.FilePath} отправлены — состояние не обновляю, повтор при следующем запуске");
        return 0;
    }

    stateStore.SetProgress(file.FilePath, newOffset, file.IsActive ? finalDate : null, file.IsActive ? finalTimeOfDayStr : null);
    stateStore.Save();
    return records.Count - dropped;
}

async Task<(bool Completed, int Dropped)> PushInBatches(List<LogRecord> records)
{
    var dropped = 0;
    string? firstReason = null;

    for (var i = 0; i < records.Count; i += batchSize)
    {
        var batch = records.GetRange(i, Math.Min(batchSize, records.Count - i));
        try
        {
            await pusher.PushAsync(batch);
            await Task.Delay(pauseBetweenBatches);
        }
        catch (LokiEntriesTooOldException ex)
        {
            // Loki никогда не примет эти записи (слишком старые) — пропускаем пакет,
            // иначе файл застрянет навсегда. Подробности печатаем один раз на файл.
            firstReason ??= ex.Message;
            dropped += batch.Count;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Ошибка при отправке батча ({batch.Count} записей): {ex.Message}");
            return (false, dropped);
        }
    }

    if (dropped > 0)
    {
        Console.WriteLine($"  {dropped} записей навсегда отклонены Loki как слишком старые, пропущены. Пример: {firstReason}");
    }

    return (true, dropped);
}