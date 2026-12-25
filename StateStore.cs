using System.Text.Json;

namespace LogNormalizer;

public class FileState
{
    public long Offset { get; set; }
    public string? LastDate { get; set; }
    public string? LastTimeOfDay { get; set; }

    // Для .bz2: число уже успешно обработанных записей после начала архива.
    // Архив при возобновлении распаковывается с начала, но обработанные записи пропускаются.
    public long ProcessedRecords { get; set; }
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
            // Поддержка старого формата ниже.
        }

        try
        {
            var legacy = JsonSerializer.Deserialize<Dictionary<string, long>>(json);
            if (legacy is not null)
                return legacy.ToDictionary(kv => kv.Key, kv => new FileState { Offset = kv.Value });
        }
        catch (JsonException)
        {
            Console.WriteLine("Не удалось прочитать файл состояния " + _statePath +
                "; использую пустое состояние.");
        }

        return new Dictionary<string, FileState>();
    }

    public FileState GetState(string filePath) =>
        _state.TryGetValue(filePath, out var state) ? state : new FileState();

    public long GetOffset(string filePath) => GetState(filePath).Offset;
    public string? GetLastDate(string filePath) => GetState(filePath).LastDate;
    public string? GetLastTimeOfDay(string filePath) => GetState(filePath).LastTimeOfDay;
    public long GetProcessedRecords(string filePath) => GetState(filePath).ProcessedRecords;

    public void SetProgress(
        string filePath,
        long offset,
        string? lastDate = null,
        string? lastTimeOfDay = null,
        long? processedRecords = null)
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
        if (processedRecords is not null)
            state.ProcessedRecords = processedRecords.Value;
    }

    public void Save()
    {
        var json = JsonSerializer.Serialize(_state, new JsonSerializerOptions { WriteIndented = true });
        var tmpPath = _statePath + ".tmp";
        File.WriteAllText(tmpPath, json);
        File.Move(tmpPath, _statePath, overwrite: true);
    }
}