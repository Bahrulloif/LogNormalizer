using System.Text.RegularExpressions;

namespace LogNormalizer;

public record DiscoveredLogFile(string FilePath, string Company, string LogDate, bool IsCompressed, bool IsActive);

public static class LogFileDiscovery
{
    private static readonly Regex CompressedFilePattern = new(
        @"^(?<company>.+?)\.log\.(?<date>\d{4}-\d{2}-\d{2})\.bz2$",
        RegexOptions.Compiled);

    private static readonly Regex DatedFilePattern = new(
        @"^(?<company>.+?)\.log\.(?<date>\d{4}-\d{2}-\d{2})$",
        RegexOptions.Compiled);

    private static readonly Regex ActiveFilePattern = new(
        @"^(?<company>.+?)\.log$",
        RegexOptions.Compiled);

    public static List<DiscoveredLogFile> Discover(string rootPath)
    {
        var results = new List<DiscoveredLogFile>();
        var allFiles = Directory.GetFiles(rootPath, "*", SearchOption.AllDirectories);
        var today = DateTime.UtcNow.Add(LogTimeZone.Offset).ToString("yyyy-MM-dd");

        foreach (var filePath in allFiles)
        {
            var fileName = Path.GetFileName(filePath);

            var compressedMatch = CompressedFilePattern.Match(fileName);
            if (compressedMatch.Success)
            {
                results.Add(new DiscoveredLogFile(filePath, compressedMatch.Groups["company"].Value, compressedMatch.Groups["date"].Value, true, false));
                continue;
            }

            var datedMatch = DatedFilePattern.Match(fileName);
            if (datedMatch.Success)
            {
                results.Add(new DiscoveredLogFile(filePath, datedMatch.Groups["company"].Value, datedMatch.Groups["date"].Value, false, false));
                continue;
            }

            var activeMatch = ActiveFilePattern.Match(fileName);
            if (activeMatch.Success)
            {
                results.Add(new DiscoveredLogFile(filePath, activeMatch.Groups["company"].Value, today, false, true));
            }
        }

        // Важно: файлы одной компании должны отправляться в Loki строго по возрастанию даты,
        // иначе Loki отклонит "запоздавшие" записи как out-of-order для этого стрима.
        return results
            .OrderBy(r => r.Company, StringComparer.Ordinal)
            .ThenBy(r => r.LogDate, StringComparer.Ordinal)
            .ThenBy(r => r.IsActive)
            .ToList();
    }
}
