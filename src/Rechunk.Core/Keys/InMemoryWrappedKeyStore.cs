namespace Rechunk;

/// <summary>AES-GCM wrapper for one scope key. The fields are ciphertext, not the scope key.</summary>
public sealed record WrappedKeyRecord(string Scope, int Version, byte[] Nonce, byte[] Tag, byte[] Ciphertext)
{
    /// <summary>Id of the key that wrapped this record. Null for a record wrapped by a local AES key.</summary>
    public string? ProtectorId { get; init; }

    /// <summary>Version of that key. Unwrap uses this version, not whatever is current later.</summary>
    public string? ProtectorVersion { get; init; }

    /// <summary>Name of the wrap algorithm, when a protector id is set.</summary>
    public string? WrapAlgorithm { get; init; }

    public override string ToString() => "wrapped-key-v" + Version.ToString(System.Globalization.CultureInfo.InvariantCulture);
}

/// <summary>
/// Where wrapped scope keys live. The in-memory store lasts for one process.
/// Rechunk.Storage.Sqlite can keep the same wrapped records in the SQLite file.
/// The store keeps copies, so a caller cannot change a record after it is saved.
/// </summary>
public interface IWrappedKeyStore
{
    ValueTask<WrappedKeyRecord?> ReadAsync(string scope, CancellationToken ct = default);

    /// <summary>Saves the record when the scope has none. False when a record was already there.</summary>
    ValueTask<bool> TryAddAsync(WrappedKeyRecord record, CancellationToken ct = default);

    /// <summary>
    /// The wrapped record at this version. The current record is included.
    /// The default only sees the current record. A store that keeps older versions overrides this.
    /// </summary>
    async ValueTask<WrappedKeyRecord?> ReadVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        var current = await ReadAsync(scope, ct).ConfigureAwait(false);
        return current is not null && current.Version == version ? current : null;
    }

    /// <summary>
    /// Saves <paramref name="next"/> as the current record for its scope and keeps the record that was current.
    /// False when the current version is not <paramref name="expectedVersion"/>.
    /// The default refuses, so a caller that needs history uses a store that overrides this.
    /// </summary>
    ValueTask<bool> TryRotateAsync(WrappedKeyRecord next, int expectedVersion, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(next);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(false);
    }
}

/// <summary>Wrapped keys for this process only. They go away when the process exits.</summary>
public sealed class InMemoryWrappedKeyStore : IWrappedKeyStore
{
    private readonly object _gate = new();
    private readonly Dictionary<string, WrappedKeyRecord> _records = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Scope, int Version), WrappedKeyRecord> _history = new();

    public ValueTask<WrappedKeyRecord?> ReadAsync(string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_records.TryGetValue(scope, out var record) ? Copy(record) : null);
        }
    }

    public ValueTask<bool> TryAddAsync(WrappedKeyRecord record, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_records.TryAdd(record.Scope, Copy(record)));
        }
    }

    public ValueTask<WrappedKeyRecord?> ReadVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_records.TryGetValue(scope, out var current) && current.Version == version)
            {
                return ValueTask.FromResult<WrappedKeyRecord?>(Copy(current));
            }

            return ValueTask.FromResult(_history.TryGetValue((scope, version), out var older) ? Copy(older) : null);
        }
    }

    public ValueTask<bool> TryRotateAsync(WrappedKeyRecord next, int expectedVersion, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(next);
        ct.ThrowIfCancellationRequested();
        if (next.Version != expectedVersion + 1)
        {
            throw new ArgumentException("The next key has to be the following version.", nameof(next));
        }

        lock (_gate)
        {
            if (!_records.TryGetValue(next.Scope, out var current) || current.Version != expectedVersion)
            {
                return ValueTask.FromResult(false);
            }

            _history[(next.Scope, current.Version)] = Copy(current);
            _records[next.Scope] = Copy(next);
            return ValueTask.FromResult(true);
        }
    }

    private static WrappedKeyRecord Copy(WrappedKeyRecord record) =>
        new(record.Scope, record.Version, Clone(record.Nonce), Clone(record.Tag), Clone(record.Ciphertext))
        {
            ProtectorId = record.ProtectorId,
            ProtectorVersion = record.ProtectorVersion,
            WrapAlgorithm = record.WrapAlgorithm,
        };

    private static byte[] Clone(byte[] value) => value is null ? Array.Empty<byte>() : (byte[])value.Clone();
}
