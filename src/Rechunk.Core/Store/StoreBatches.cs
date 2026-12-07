namespace Rechunk;

/// <summary>
/// A batch stopped because one call threw. <see cref="Completed"/> is the results of the calls that finished, in order.
/// <see cref="Exception.InnerException"/> is the error from the call that did not finish. Nothing after that call was started.
/// </summary>
public sealed class BatchFailedException<T> : Exception
{
    public BatchFailedException(IReadOnlyList<T> completed, Exception inner)
        : base(MessageOf(inner), inner)
    {
        ArgumentNullException.ThrowIfNull(completed);
        Completed = completed;
    }

    private static string MessageOf(Exception inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        return inner.Message;
    }

    /// <summary>Results of the calls that finished before the failure. The failed call is not included.</summary>
    public IReadOnlyList<T> Completed { get; }
}

/// <summary>What a band lookup found for one fingerprint. Empty when that stage is off or the chunk has no signature.</summary>
public readonly record struct BandLookup(
    IReadOnlyList<NearDuplicateMatch> SimHash,
    IReadOnlyList<NearDuplicateMatch> MinHash);

internal static class StoreBatches
{
    public static async ValueTask<IReadOnlyList<TResult>> EachAsync<TItem, TResult>(
        IReadOnlyList<TItem> items,
        Func<TItem, CancellationToken, ValueTask<TResult>> call,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentNullException.ThrowIfNull(call);
        var results = new List<TResult>(items.Count);
        for (var i = 0; i < items.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                results.Add(await call(items[i], ct).ConfigureAwait(false));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new BatchFailedException<TResult>(results.ToArray(), ex);
            }
        }

        return results;
    }
}
