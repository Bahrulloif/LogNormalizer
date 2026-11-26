using System.Text.Json;

namespace LogNormalizer;

public class FileState
{
    public long Offset { get; set; }

    // Дата последней обработанной строки. Используется только для "живых" (недатированных)
    // .log-файлов, чтобы корректно продолжить нумерацию дней между запусками,
    // даже если normalizer не запускался ровно в полночь.
    public string? LastDate { get; set; }

    // Время суток последней обработанной строки (для определения перехода через полночь).
    // Обязательно должно переживать перезапуск процесса: полночь может прийтись ровно
    // на границу между двумя запусками cron, и тогда новому запуску не с чем сравнить
    // первую же строку, если это время не сохранено с прошлого раза.
    public string? LastTimeOfDay { get; set; }
}

public class StateStore
{
    private readonly string _statePath;
    private readonly Dictionary<string, FileState> _state;

    public StateStore(string statePath)
    {
        _statePath = statePath;
        _state = Load();
    }

    private Dictionary<string, FileState> Load()
    {
        if (!File.Exists(_statePath))
            return new Dictionary<string, FileState>();

        var json = File.ReadAllText(_statePath);

        try
        {
            var loaded = JsonSerializer.Deserialize<Dictionary<string, FileState>>(json);
            if (loaded is not null)
                return loaded;
        }
        catch (JsonException)
        {
            // Возможно, это старый формат состояния (простой offset без даты) — пробуем ниже.
        }

        try
        {
            var legacy = JsonSerializer.Deserialize<Dictionary<string, long>>(json);
            if (legacy is not null)
                return legacy.ToDictionary(kv => kv.Key, kv => new FileState { Offset = kv.Value });
        }
        catch (JsonException)
        {
            Console.WriteLine($"Не удалось прочитать файл состояния {_statePath}, начинаю с чистого состояния.");
        }

        return new Dictionary<string, FileState>();
    }

    public long GetOffset(string filePath)
    {
        return _state.TryGetValue(filePath, out var state) ? state.Offset : 0;
    }

    public string? GetLastDate(string filePath)
    {
        return _state.TryGetValue(filePath, out var state) ? state.LastDate : null;
    }

    public string? GetLastTimeOfDay(string filePath)
    {
        return _state.TryGetValue(filePath, out var state) ? state.LastTimeOfDay : null;
    }

    public void SetProgress(string filePath, long offset, string? lastDate = null, string? lastTimeOfDay = null)
    {
        if (!_state.TryGetValue(filePath, out var state))
        {
            state = new FileState();
            _state[filePath] = state;
        }

        state.Offset = offset;
        if (lastDate is not null)
            state.LastDate = lastDate;
        if (lastTimeOfDay is not null)
            state.LastTimeOfDay = lastTimeOfDay;
    }

    public void Save()
    {
        var json = JsonSerializer.Serialize(_state, new JsonSerializerOptions { WriteIndented = true });
        var tmpPath = _statePath + ".tmp";
        File.WriteAllText(tmpPath, json);
        File.Move(tmpPath, _statePath, overwrite: true);
    }
}
