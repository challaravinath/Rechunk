using System.Diagnostics;
using System.IO.Compression;
using System.Security.Cryptography;

namespace Rechunk.RealData;

/// <summary>
/// Downloads a pinned file into the temp folder and checks the SHA-256. Nothing is written into the repo.
/// </summary>
public static class DataCache
{
    public static async Task<string> GetAsync(string fileName, string url, string sha256, string? userAgent = null)
    {
        Directory.CreateDirectory(Pins.CacheRoot);
        var path = Path.Combine(Pins.CacheRoot, fileName);
        if (File.Exists(path) && Hash(path) == sha256)
        {
            Console.WriteLine("cached " + fileName + " sha256 " + sha256);
            return path;
        }

        var partial = path + ".partial";
        Console.WriteLine("downloading " + url);
        using var http = new HttpClient();
        http.Timeout = TimeSpan.FromMinutes(30);
        if (!string.IsNullOrEmpty(userAgent))
        {
            http.DefaultRequestHeaders.UserAgent.ParseAdd(userAgent);
        }

        using var response = await http.GetAsync(url, HttpCompletionOption.ResponseHeadersRead);
        response.EnsureSuccessStatusCode();
        await using (var source = await response.Content.ReadAsStreamAsync())
        await using (var dest = File.Create(partial))
        {
            await source.CopyToAsync(dest);
        }

        var got = Hash(partial);
        if (!string.Equals(got, sha256, StringComparison.OrdinalIgnoreCase))
        {
            File.Delete(partial);
            throw new InvalidDataException("SHA-256 of " + fileName + " was " + got + ", expected " + sha256 + ".");
        }

        File.Move(partial, path, overwrite: true);
        Console.WriteLine("saved " + path);
        return path;
    }

    public static string Hash(string path)
    {
        using var stream = File.OpenRead(path);
        return Convert.ToHexString(SHA256.HashData(stream)).ToLowerInvariant();
    }

    public static async Task EnsureDocsAsync()
    {
        var root = Path.Combine(Pins.CacheRoot, "dotnet-docs");
        var oldDir = Path.Combine(Pins.CacheRoot, "docs-old");
        var newDir = Path.Combine(Pins.CacheRoot, "docs-new");
        if (CommitIs(oldDir, Pins.DocsOldCommit) && CommitIs(newDir, Pins.DocsNewCommit))
        {
            Console.WriteLine("docs checkouts are already at the pinned commits");
            return;
        }

        if (!Directory.Exists(Path.Combine(root, ".git")))
        {
            Run("git", "clone --filter=blob:none --sparse " + Pins.DocsRepo + " " + root);
        }

        Run("git", "-C " + root + " sparse-checkout set docs");
        Run("git", "-C " + root + " fetch --depth 1 origin " + Pins.DocsOldCommit);
        Run("git", "-C " + root + " fetch --depth 1 origin " + Pins.DocsNewCommit);
        Checkout(root, oldDir, Pins.DocsOldCommit);
        Checkout(root, newDir, Pins.DocsNewCommit);
    }

    public static Stream OpenZipEntry(string zipPath, string endsWith)
    {
        var zip = ZipFile.OpenRead(zipPath);
        var entry = zip.Entries.FirstOrDefault(e => e.FullName.EndsWith(endsWith, StringComparison.OrdinalIgnoreCase));
        if (entry is null)
        {
            zip.Dispose();
            throw new FileNotFoundException("No " + endsWith + " entry in " + zipPath);
        }

        return new ZipEntryStream(zip, entry.Open());
    }

    private static bool CommitIs(string dir, string commit)
    {
        if (!Directory.Exists(dir))
        {
            return false;
        }

        var got = RunCapture("git", "-C " + dir + " rev-parse HEAD");
        return string.Equals(got.Trim(), commit, StringComparison.OrdinalIgnoreCase);
    }

    private static void Checkout(string root, string dest, string commit)
    {
        if (Directory.Exists(dest))
        {
            Run("git", "-C " + root + " worktree remove --force " + dest);
        }

        Run("git", "-C " + root + " worktree add --detach " + dest + " " + commit);
    }

    private static void Run(string file, string args)
    {
        var code = RunCore(file, args, out var text);
        if (code != 0)
        {
            throw new InvalidOperationException(file + " " + args + " failed: " + text);
        }
    }

    private static string RunCapture(string file, string args)
    {
        var code = RunCore(file, args, out var text);
        if (code != 0)
        {
            throw new InvalidOperationException(file + " " + args + " failed: " + text);
        }

        return text;
    }

    private static int RunCore(string file, string args, out string text)
    {
        using var process = new Process();
        process.StartInfo = new ProcessStartInfo(file, args)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        process.Start();
        var stdout = process.StandardOutput.ReadToEnd();
        var stderr = process.StandardError.ReadToEnd();
        process.WaitForExit();
        text = stdout + stderr;
        return process.ExitCode;
    }

    private sealed class ZipEntryStream(ZipArchive zip, Stream entry) : Stream
    {
        public override bool CanRead => entry.CanRead;

        public override bool CanSeek => entry.CanSeek;

        public override bool CanWrite => false;

        public override long Length => entry.Length;

        public override long Position
        {
            get => entry.Position;
            set => entry.Position = value;
        }

        public override void Flush() => entry.Flush();

        public override int Read(byte[] buffer, int offset, int count) => entry.Read(buffer, offset, count);

        public override long Seek(long offset, SeekOrigin origin) => entry.Seek(offset, origin);

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                entry.Dispose();
                zip.Dispose();
            }

            base.Dispose(disposing);
        }
    }
}
