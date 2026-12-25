using System.Text.Json.Serialization;

namespace LogNormalizer;

/// <summary>
/// Нормализованная запись лога. Служебные поля checkpoint не попадают в Loki payload.
/// </summary>
public class LogRecord
{
    public required string Timestamp { get; set; }
    public required string Company { get; set; }
    public required string Level { get; set; }
    public required string Thread { get; set; }
    public required string Logger { get; set; }
    public required string Message { get; set; }
    public required string SourceFile { get; set; }

    [JsonIgnore] public long CheckpointOffset { get; set; }
    [JsonIgnore] public long RecordIndex { get; set; }
    [JsonIgnore] public string RecordDate { get; set; } = "";
    [JsonIgnore] public string RecordTimeOfDay { get; set; } = "";
}