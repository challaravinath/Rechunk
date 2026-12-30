using System.Security.Cryptography;
using System.Text;

namespace Rechunk.Chaos;

/// <summary>
/// Deterministic synthetic documents for one worker operation. The text is built from a hash of the
/// worker and operation indexes, so it stays the same across processes and frameworks.
/// </summary>
public static class WorkerDocuments
{
    /// <summary>Scope used when the worker is not given another one.</summary>
    public const string DefaultScope = "chaos";

    private const int TokenCount = 32;

    /// <summary>Document id for this worker operation. Distinct across workers and operations.</summary>
    public static DocumentId Id(int workerIndex, int operationIndex) =>
        new("chaos-w" + workerIndex + "-op" + operationIndex);

    /// <summary>
    /// One chunk of dissimilar tokens. Two operations share almost no words, so SimHash and MinHash
    /// do not treat them as near copies.
    /// </summary>
    public static IReadOnlyList<ChunkInput> Chunks(int workerIndex, int operationIndex)
    {
        if (workerIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(workerIndex), "workerIndex can not be negative.");
        }

        if (operationIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(operationIndex), "operationIndex can not be negative.");
        }

        var words = new string[TokenCount];
        for (var i = 0; i < TokenCount; i++)
        {
            var material = "chaos-doc-" + workerIndex + "-" + operationIndex + "-" + i;
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(material));
            words[i] = "t" + Convert.ToHexString(hash).ToLowerInvariant()[..12];
        }

        return new[] { new ChunkInput(0, string.Join(' ', words)) };
    }
}

/// <summary>Cheap deterministic embedder. The vector is a hash of the text, not a model call.</summary>
public sealed class HashEmbedder : IChunkEmbedder
{
    /// <inheritdoc />
    public string ModelId => "chaos-hash";

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(
        IReadOnlyList<string> texts, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(texts);
        ct.ThrowIfCancellationRequested();
        var vectors = new ReadOnlyMemory<float>[texts.Count];
        for (var i = 0; i < texts.Count; i++)
        {
            vectors[i] = Vector(texts[i] ?? throw new ArgumentException("Texts can not contain null.", nameof(texts)));
        }

        return ValueTask.FromResult<IReadOnlyList<ReadOnlyMemory<float>>>(vectors);
    }

    private static float[] Vector(string text)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        var values = new float[8];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = hash[i] / 255f;
        }

        return values;
    }
}
