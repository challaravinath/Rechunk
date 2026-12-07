using System.Data;
using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

/// <summary>
/// Counts statements while a test holds a scope. Production never starts one, so the count stays off.
/// </summary>
internal static class SqliteCommandCounter
{
    private static readonly AsyncLocal<Scope?> Slot = new();

    internal static bool IsActive => Slot.Value is not null;

    internal static Scope Start()
    {
        var scope = new Scope();
        Slot.Value = scope;
        return scope;
    }

    internal static void Note(string? commandText)
    {
        var scope = Slot.Value;
        if (scope is null)
        {
            return;
        }

        scope.Commands++;
        if (commandText is not null
            && commandText.TrimStart().StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase))
        {
            scope.Transactions++;
        }
    }

    internal sealed class Scope : IDisposable
    {
        public int Commands;
        public int Transactions;

        public void Dispose()
        {
            if (ReferenceEquals(Slot.Value, this))
            {
                Slot.Value = null;
            }
        }
    }
}

internal sealed class CountingSqliteConnection : SqliteConnection
{
    public CountingSqliteConnection(string connectionString)
        : base(connectionString)
    {
    }

    public override SqliteCommand CreateCommand()
    {
        var command = new CountingSqliteCommand(this);
        // A command opened during BeginTransaction has to carry that transaction, which is what the base factory does.
        if (Transaction is not null)
        {
            command.Transaction = Transaction;
        }

        return command;
    }
}

internal sealed class CountingSqliteCommand : SqliteCommand
{
    public CountingSqliteCommand(SqliteConnection connection)
        : base(null, connection)
    {
    }

    public override SqliteDataReader ExecuteReader(CommandBehavior behavior)
    {
        SqliteCommandCounter.Note(CommandText);
        return base.ExecuteReader(behavior);
    }
}
