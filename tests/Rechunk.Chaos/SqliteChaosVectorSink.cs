using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Data.Sqlite;

namespace Rechunk.Chaos;

/// <summary>
/// SQLite vector sink for multi-process chaos runs. Vectors are stored in a file, so a row committed
/// by one process is still there after that process is killed and another process opens the same path.
/// An upsert of an existing scope and id replaces that row. Deleting an id that is already gone succeeds.
/// </summary>
public sealed class SqliteChaosVectorSink : IVectorSink, IDisposable, IAsyncDisposable
{
    private static readonly string UpsertSql =
        "INSERT INTO " + SqliteChaosVectorConnection.Table +
        " (scope, id, document, revision, body, vector, model, language) " +
        "VALUES ($scope, $id, $document, $revision, $body, $vector, $model, $language) " +
        "ON CONFLICT (scope, id) DO UPDATE SET document = excluded.document, revision = excluded.revision, " +
        "body = excluded.body, vector = excluded.vector, model = excluded.model, language = excluded.language;";

    private static readonly string DeleteSql =
        "DELETE FROM " + SqliteChaosVectorConnection.Table + " WHERE scope = $scope AND id = $id;";

    private static readonly string ListSql =
        "SELECT id FROM " + SqliteChaosVectorConnection.Table + " WHERE scope = $scope ORDER BY id;";

    private static readonly string CountAllSql = "SELECT COUNT(*) FROM " + SqliteChaosVectorConnection.Table + ";";

    private static readonly string CountScopeSql =
        "SELECT COUNT(*) FROM " + SqliteChaosVectorConnection.Table + " WHERE scope = $scope;";

    private static readonly string FindSql =
        "SELECT document, revision, body, vector, model, language FROM " + SqliteChaosVectorConnection.Table +
        " WHERE scope = $scope AND id = $id;";

    private readonly SqliteChaosVectorConnection _database;

    public SqliteChaosVectorSink(string databasePath) => _database = new SqliteChaosVectorConnection(databasePath);

    /// <summary>Full path of the SQLite file.</summary>
    public string DatabasePath => _database.DatabasePath;

    public ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(chunks);
        if (chunks.Count == 0)
        {
            ct.ThrowIfCancellationRequested();
            return ValueTask.CompletedTask;
        }

        _database.InTransaction(connection =>
        {
            using var command = connection.CreateCommand();
            command.CommandText = UpsertSql;
            var scopeParam = command.Parameters.Add("$scope", SqliteType.Text);
            var idParam = command.Parameters.Add("$id", SqliteType.Text);
            var documentParam = command.Parameters.Add("$document", SqliteType.Text);
            var revisionParam = command.Parameters.Add("$revision", SqliteType.Integer);
            var bodyParam = command.Parameters.Add("$body", SqliteType.Text);
            var vectorParam = command.Parameters.Add("$vector", SqliteType.Blob);
            var modelParam = command.Parameters.Add("$model", SqliteType.Text);
            var languageParam = command.Parameters.Add("$language", SqliteType.Text);
            foreach (var chunk in chunks)
            {
                ct.ThrowIfCancellationRequested();
                var row = Validate(chunk);
                scopeParam.Value = row.Scope;
                idParam.Value = row.Id;
                documentParam.Value = row.Document;
                revisionParam.Value = row.Revision;
                bodyParam.Value = row.Text;
                vectorParam.Value = WriteVector(chunk.Vector);
                modelParam.Value = row.Model;
                languageParam.Value = (object?)chunk.Language ?? DBNull.Value;
                command.ExecuteNonQuery();
            }
        }, ct);
        return ValueTask.CompletedTask;
    }

    /// <summary>Deletes one vector. An id that is already gone succeeds.</summary>
    public ValueTask DeleteAsync(string scope, ChunkId id, CancellationToken ct = default) =>
        DeleteAsync(scope, new[] { id }, ct);

    public ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(ids);
        if (ids.Count == 0)
        {
            ct.ThrowIfCancellationRequested();
            return ValueTask.CompletedTask;
        }

        _database.InTransaction(connection =>
        {
            using var command = connection.CreateCommand();
            command.CommandText = DeleteSql;
            command.Parameters.Add("$scope", SqliteType.Text).Value = scope;
            var idParam = command.Parameters.Add("$id", SqliteType.Text);
            foreach (var id in ids)
            {
                ct.ThrowIfCancellationRequested();
                ArgumentException.ThrowIfNullOrWhiteSpace(id.Value, nameof(ids));
                idParam.Value = id.Value;
                command.ExecuteNonQuery();
            }
        }, ct);
        return ValueTask.CompletedTask;
    }

    public async IAsyncEnumerable<ChunkId> ListIdsAsync(
        string scope,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        var ids = new List<ChunkId>();
        _database.Execute(connection =>
        {
            using var command = connection.CreateCommand();
            command.CommandText = ListSql;
            command.Parameters.Add("$scope", SqliteType.Text).Value = scope;
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                ct.ThrowIfCancellationRequested();
                ids.Add(new ChunkId(reader.GetString(0)));
            }
        }, ct);

        // Yield after the connection lock is released, so the caller can enter the sink again.
        await Task.CompletedTask.ConfigureAwait(false);
        foreach (var id in ids)
        {
            ct.ThrowIfCancellationRequested();
            yield return id;
        }
    }

    /// <summary>How many vectors are stored, in every scope.</summary>
    public ValueTask<int> CountAsync(CancellationToken ct = default) => ValueTask.FromResult(Count(null, ct));

    /// <summary>How many vectors are stored in this scope.</summary>
    public ValueTask<int> CountAsync(string scope, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        return ValueTask.FromResult(Count(scope, ct));
    }

    /// <summary>The stored chunk, or null when this scope has no row for the id.</summary>
    public ValueTask<EmbeddedChunk?> FindAsync(string scope, ChunkId id, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value, nameof(id));
        EmbeddedChunk? found = null;
        _database.Execute(connection =>
        {
            using var command = connection.CreateCommand();
            command.CommandText = FindSql;
            command.Parameters.Add("$scope", SqliteType.Text).Value = scope;
            command.Parameters.Add("$id", SqliteType.Text).Value = id.Value;
            using var reader = command.ExecuteReader();
            if (!reader.Read())
            {
                return;
            }

            found = new EmbeddedChunk(
                id,
                new DocumentId(reader.GetString(0)),
                reader.GetInt32(1),
                reader.GetString(2),
                ReadVector(reader, 3),
                reader.GetString(4),
                scope,
                reader.IsDBNull(5) ? null : reader.GetString(5));
        }, ct);
        return ValueTask.FromResult(found);
    }

    public void Dispose() => _database.Dispose();

    public ValueTask DisposeAsync() => _database.DisposeAsync();

    private int Count(string? scope, CancellationToken ct)
    {
        var count = 0;
        _database.Execute(connection =>
        {
            using var command = connection.CreateCommand();
            command.CommandText = scope is null ? CountAllSql : CountScopeSql;
            if (scope is not null)
            {
                command.Parameters.Add("$scope", SqliteType.Text).Value = scope;
            }

            count = AsInt(command.ExecuteScalar());
        }, ct);
        return count;
    }

    private readonly record struct ValidRow(string Scope, string Id, string Document, int Revision, string Text, string Model);

    private static ValidRow Validate(EmbeddedChunk chunk)
    {
        ArgumentNullException.ThrowIfNull(chunk);
        var scope = chunk.Scope;
        ArgumentException.ThrowIfNullOrWhiteSpace(scope, nameof(chunk));
        ArgumentException.ThrowIfNullOrWhiteSpace(chunk.Id.Value, nameof(chunk));
        var document = chunk.Document.Value;
        ArgumentNullException.ThrowIfNull(document);
        ArgumentNullException.ThrowIfNull(chunk.Text);
        ArgumentNullException.ThrowIfNull(chunk.EmbeddingModel);
        return new ValidRow(scope, chunk.Id.Value, document, chunk.Revision, chunk.Text, chunk.EmbeddingModel);
    }

    private static byte[] WriteVector(ReadOnlyMemory<float> vector)
    {
        var bytes = new byte[checked(vector.Length * sizeof(float))];
        MemoryMarshal.AsBytes(vector.Span).CopyTo(bytes);
        return bytes;
    }

    private static float[] ReadVector(SqliteDataReader reader, int ordinal)
    {
        var bytes = reader.GetFieldValue<byte[]>(ordinal);
        if (bytes.Length % sizeof(float) != 0)
        {
            throw new InvalidDataException("The stored vector length is not a multiple of four bytes.");
        }

        var vector = new float[bytes.Length / sizeof(float)];
        bytes.CopyTo(MemoryMarshal.AsBytes(vector.AsSpan()));
        return vector;
    }

    private static int AsInt(object? value) => value switch
    {
        long n => checked((int)n),
        int n => n,
        _ => throw new InvalidOperationException("Expected an integer from SQLite."),
    };
}
