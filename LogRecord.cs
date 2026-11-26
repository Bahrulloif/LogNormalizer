namespace LogNormalizer;

/// <summary>
/// Единая нормализованная структура записи лога,
/// независимо от того, из какой компании и в каком исходном формате она пришла.
/// </summary>
public class LogRecord
{
    public required string Timestamp { get; set; }   // ISO 8601, например 2026-09-06T00:01:47.707
    public required string Company { get; set; }      // winmobile, babilon-m, ...
    public required string Level { get; set; }        // INFO, DEBUG, ERROR
    public required string Thread { get; set; }        // имя потока, может содержать пробелы
    public required string Logger { get; set; }        // очищенное имя логгера (без :info:104)
    public required string Message { get; set; }        // текст сообщения, может быть многострочным
    public required string SourceFile { get; set; }     // имя исходного файла лога
}
