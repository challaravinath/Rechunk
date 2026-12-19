using Microsoft.Data.Sqlite;

namespace Rechunk.Chaos;

/// <summary>
/// One SQLite connection for a chaos vector file. WAL, synchronous FULL, and a 5000 millisecond busy
/// timeout are set on open. A commit returns only after the frame is on disk, so a kill -9 after a
/// successful call leaves the row for the next process that opens <see cref="DatabasePath"/>.
/// </summary>
internal sealed class SqliteChaosVectorConnection : IDisposable, IAsyncDisposable
{
    internal const string Table = "chaos_vector";

    private const string CreateSql =
        "CREATE TABLE IF NOT EXISTS " + Table + " (" +
        "scope TEXT NOT NULL, id TEXT NOT NULL, document TEXT NOT NULL, revision INTEGER NOT NULL, " +
        "body TEXT NOT NULL, vector BLOB NOT NULL, model TEXT NOT NULL, language TEXT, " +
        "PRIMARY KEY (scope, id)) WITHOUT ROWID;";

    private readonly SqliteConnection _connection;
    private readonly object _gate = new();
    private bool _disposed;

    internal SqliteChaosVectorConnection(string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        if (databasePath.Contains(":memory:", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException(
                "A file path is required so another process can open the same vectors.",
                nameof(databasePath));
        }

        DatabasePath = Path.GetFullPath(databasePath);
        var directory = Path.GetDirectoryName(DatabasePath);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        var builder = new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Private,
            Pooling = false,
            DefaultTimeout = 5,
        };

        _connection = new SqliteConnection(builder.ConnectionString);
        try
        {
            _connection.Open();
            ApplyPragmas(_connection);
            Run(_connection, CreateSql);
        }
        catch
        {
            _connection.Dispose();
            throw;
        }
    }

    internal string DatabasePath { get; }

    internal void Execute(Action<SqliteConnection> work, CancellationToken ct) => Locked(work, ct);

    internal void InTransaction(Action<SqliteConnection> work, CancellationToken ct) =>
        Locked(connection =>
        {
            Run(connection, "BEGIN IMMEDIATE;");
            try
            {
                work(connection);
                Run(connection, "COMMIT;");
            }
            catch (Exception original)
            {
                try
                {
                    Run(connection, "ROLLBACK;");
                }
                catch (Exception rollback)
                {
                    throw new AggregateException(original, rollback);
                }

                throw;
            }
        }, ct);

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            SqliteConnection.ClearPool(_connection);
            _connection.Dispose();
        }
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    private void Locked(Action<SqliteConnection> work, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(SqliteChaosVectorConnection));
            }

            ct.ThrowIfCancellationRequested();
            work(_connection);
        }
    }

    // Readers in other processes do not block this writer. FULL waits for the frame to reach disk.
    // busy_timeout waits for the write lock instead of failing the call.
    private static void ApplyPragmas(SqliteConnection connection)
    {
        var journal = Scalar(connection, "PRAGMA journal_mode=WAL;");
        if (journal is not string mode || !string.Equals(mode, "wal", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("SQLite journal_mode is '" + journal + "', not WAL.");
        }

        Run(connection, "PRAGMA synchronous=FULL;");
        var synchronous = AsInt(Scalar(connection, "PRAGMA synchronous;"));
        if (synchronous != 2)
        {
            throw new InvalidOperationException("SQLite synchronous is " + synchronous + ", not FULL (2).");
        }

        Run(connection, "PRAGMA busy_timeout=5000;");
        var busy = AsInt(Scalar(connection, "PRAGMA busy_timeout;"));
        if (busy != 5000)
        {
            throw new InvalidOperationException("SQLite busy_timeout is " + busy + ", not 5000.");
        }
    }

    private static void Run(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static object? Scalar(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    private static int AsInt(object? value) => value switch
    {
        long n => checked((int)n),
        int n => n,
        _ => throw new InvalidOperationException("Expected an integer from SQLite."),
    };
}
