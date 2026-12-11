using System.Globalization;

namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static string HostCpu()
    {
        var fromProc = ReadCpuModel();
        if (!string.IsNullOrEmpty(fromProc))
        {
            return fromProc;
        }

        return Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER")?.Trim() ?? "";
    }

    private static string HostMemory()
    {
        var fromProc = ReadMemTotal();
        if (!string.IsNullOrEmpty(fromProc))
        {
            return fromProc;
        }

        var bytes = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        if (bytes <= 0)
        {
            return "";
        }

        var gib = bytes / 1024d / 1024d / 1024d;
        return gib.ToString("0.0", CultureInfo.InvariantCulture) + " GiB";
    }

    private static string HostRunner()
    {
        var parts = new List<string>();
        AddRunnerPart(parts, Environment.GetEnvironmentVariable("RUNNER_NAME"));
        AddRunnerPart(parts, Environment.GetEnvironmentVariable("RUNNER_OS"));
        AddRunnerPart(parts, Environment.GetEnvironmentVariable("RUNNER_ARCH"));
        var run = Environment.GetEnvironmentVariable("GITHUB_RUN_ID");
        if (!string.IsNullOrWhiteSpace(run))
        {
            parts.Add("run " + run.Trim());
        }

        return string.Join(", ", parts);
    }

    private static void AddRunnerPart(List<string> parts, string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            parts.Add(value.Trim());
        }
    }

    private static string ReadCpuModel()
    {
        if (!File.Exists("/proc/cpuinfo"))
        {
            return "";
        }

        try
        {
            foreach (var line in File.ReadLines("/proc/cpuinfo"))
            {
                if (!line.StartsWith("model name", StringComparison.Ordinal))
                {
                    continue;
                }

                var colon = line.IndexOf(':');
                if (colon >= 0)
                {
                    return line[(colon + 1)..].Trim();
                }
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }

        return "";
    }

    private static string ReadMemTotal()
    {
        if (!File.Exists("/proc/meminfo"))
        {
            return "";
        }

        try
        {
            foreach (var line in File.ReadLines("/proc/meminfo"))
            {
                if (!line.StartsWith("MemTotal:", StringComparison.Ordinal))
                {
                    continue;
                }

                var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (parts.Length >= 3
                    && parts[2] == "kB"
                    && long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var kb)
                    && kb > 0)
                {
                    var gib = kb / 1024d / 1024d;
                    return gib.ToString("0.0", CultureInfo.InvariantCulture) + " GiB";
                }
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }

        return "";
    }
}
