namespace Rechunk;

/// <summary>
/// The current key for a scope. A missing key throws <see cref="KeyUnavailableException"/>.
/// Callers must not invent an unkeyed id when that happens.
/// </summary>
public interface IKeyProvider
{
    ValueTask<ScopeKey> GetRequiredAsync(string scope, CancellationToken ct = default);

    /// <summary>
    /// The scope key at this version, including one that is no longer current.
    /// Null when the scope has no key, or when that version was never saved.
    /// The default returns the current key only when its version matches.
    /// A provider that keeps older versions overrides this.
    /// </summary>
    async ValueTask<ScopeKey?> GetVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        if (version < 1)
        {
            return null;
        }

        try
        {
            var current = await GetRequiredAsync(scope, ct).ConfigureAwait(false);
            return current.Version == version ? current : null;
        }
        catch (KeyUnavailableException)
        {
            return null;
        }
    }

    /// <summary>A key already unwrapped in this process. False when nothing is loaded.</summary>
    bool TryGetCached(string scope, out ScopeKey key);
}

/// <summary>Keyed work was requested and this process has no key for the scope.</summary>
public sealed class KeyUnavailableException : InvalidOperationException
{
    public KeyUnavailableException(string scope)
        : base("No key is available for scope '" + scope + "'. Create a scope key before use.")
    {
        Scope = scope ?? string.Empty;
    }

    public string Scope { get; }
}
