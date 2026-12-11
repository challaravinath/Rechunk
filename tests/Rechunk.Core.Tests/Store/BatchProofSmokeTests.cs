using System.Text.Json;
using Rechunk.RealData;

namespace Rechunk.Core.Tests.Store;

public class BatchProofSmokeTests
{
    [Fact]
    public async Task A_smoke_run_passes_on_memory_and_sqlite_without_servers()
    {
        var root = Path.Combine(Path.GetTempPath(), "rechunk-proof-smoke-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
        const string phrase = "cedar notebook";
        await File.WriteAllTextAsync(Path.Combine(root, "note.md"), Body(phrase));
        var output = Path.Combine(root, "out");

        var code = await BatchProof.RunAsync(
        [
            "--batch-proof",
            "--smoke",
            "--folder",
            root,
            "--out",
            output,
        ]);

        var markdown = await File.ReadAllTextAsync(Path.Combine(output, "batch-proof.md"));
        var json = await File.ReadAllTextAsync(Path.Combine(output, "batch-proof.json"));
        Assert.DoesNotContain(phrase, markdown);
        Assert.DoesNotContain(phrase, json);
        Assert.DoesNotContain("Short extra note", markdown);
        Assert.DoesNotContain("Short extra note", json);
        Assert.DoesNotContain(Pins.DocsOldCommit, markdown);
        Assert.DoesNotContain(Pins.DocsOldCommit, json);
        Assert.Contains("## Limits", markdown);
        Assert.Contains("Chunk text is not written out.", markdown);
        Assert.Contains("| median ms per chunk |", markdown);
        Assert.Contains("| p95 ms per chunk |", markdown);
        Assert.Contains("| median ms per batch |", markdown);
        Assert.Contains("| p95 ms per batch |", markdown);
        Assert.Contains("| round trips |", markdown);
        Assert.Contains("### WritePathInvariant", markdown);
        Assert.Contains("| CPU |", markdown);
        Assert.Contains("| memory |", markdown);
        Assert.Contains("| runner |", markdown);
        Assert.Contains("| processors |", markdown);

        using var doc = JsonDocument.Parse(json);
        var rootElement = doc.RootElement;
        Assert.Equal(0, code);
        Assert.True(rootElement.GetProperty("ok").GetBoolean());
        var dataset = rootElement.GetProperty("dataset");
        Assert.Equal("local-folder", dataset.GetProperty("source").GetString());
        Assert.Equal(JsonValueKind.Null, dataset.GetProperty("pin").ValueKind);
        Assert.Equal(JsonValueKind.Null, dataset.GetProperty("license").ValueKind);
        Assert.Equal("", dataset.GetProperty("attribution").GetString());
        Assert.Contains("Chunk text is not written out.", rootElement.GetProperty("limits").GetString());
        var env = rootElement.GetProperty("environment");
        var cpu = env.GetProperty("cpu").GetString();
        var memory = env.GetProperty("memory").GetString();
        Assert.False(string.IsNullOrWhiteSpace(env.GetProperty("os").GetString()));
        Assert.False(string.IsNullOrWhiteSpace(env.GetProperty("framework").GetString()));
        Assert.True(env.GetProperty("processorCount").GetInt32() > 0);
        Assert.False(string.IsNullOrWhiteSpace(cpu));
        Assert.False(string.IsNullOrWhiteSpace(memory));
        Assert.Contains("GiB", memory, StringComparison.Ordinal);
        Assert.Contains(cpu!, markdown, StringComparison.Ordinal);
        Assert.Contains(memory!, markdown, StringComparison.Ordinal);

        var stores = rootElement.GetProperty("stores").EnumerateArray().ToList();
        Assert.Equal(new[] { "InMemory", "SQLite" }, stores.Select(store => store.GetProperty("name").GetString()).ToArray());
        foreach (var store in stores)
        {
            Assert.True(store.GetProperty("ran").GetBoolean());
            foreach (var size in store.GetProperty("sizes").EnumerateArray())
            {
                foreach (var check in size.GetProperty("checks").EnumerateArray())
                {
                    Assert.True(
                        check.GetProperty("pass").GetBoolean(),
                        check.GetProperty("name").GetString() + " " + check.GetProperty("detail").GetString());
                }
            }

            foreach (var check in store.GetProperty("race").GetProperty("checks").EnumerateArray())
            {
                Assert.True(
                    check.GetProperty("pass").GetBoolean(),
                    check.GetProperty("name").GetString() + " " + check.GetProperty("detail").GetString());
            }
        }

        Assert.Contains("result: pass", markdown);
        Assert.DoesNotContain("RECHUNK_REDIS", markdown);
        Assert.DoesNotContain("RECHUNK_SQLSERVER", markdown);
    }

    private static string Body(string phrase)
    {
        var words = new List<string>
        {
            "alpha", "bravo", "cedar", "notebook", "delta", "echo", "foxtrot", "golf",
            "hotel", "india", "juliet", "kilo", "lima", "mike", "november", "oscar",
            "papa", "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey",
            "yellow", "zebra", "amber", "birch", "copper", "drift", "ember", "flint",
        };
        var line = new List<string>();
        for (var i = 0; i < 100; i++)
        {
            line.Add(words[i % words.Count]);
        }

        line.Insert(10, phrase.Split(' ')[0]);
        line.Insert(11, phrase.Split(' ')[1]);
        return string.Join(' ', line) + "\n\nShort extra note.\n";
    }
}
