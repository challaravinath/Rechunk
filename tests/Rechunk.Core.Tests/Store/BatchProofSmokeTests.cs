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

        using var doc = JsonDocument.Parse(json);
        var rootElement = doc.RootElement;
        Assert.Equal(0, code);
        Assert.True(rootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("local-folder", rootElement.GetProperty("dataset").GetProperty("source").GetString());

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
