using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// Counts server round trips while a test holds a scope. Production never starts one, so the count stays off.
/// The number is what SQL Server reports for the connection, added when that connection closes.
/// </summary>
internal static class SqlServerRoundTrips
{
    private static readonly AsyncLocal<Scope?> Slot = new();
    private static readonly ConditionalWeakTable<SqlConnection, object> Noted = new();
    private static readonly object Marker = new();

    internal static Scope Start()
    {
        var scope = new Scope();
        Slot.Value = scope;
        return scope;
    }

    internal static void Add(int trips)
    {
        var scope = Slot.Value;
        if (scope is not null)
        {
            scope.RoundTrips += trips;
        }
    }

    internal static async Task<SqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        connection.StatisticsEnabled = true;
        connection.ResetStatistics();
        connection.StateChange += (_, e) =>
        {
            if (e.OriginalState == ConnectionState.Open && e.CurrentState == ConnectionState.Closed)
            {
                Note(connection);
            }
        };
        return connection;
    }

    private static void Note(SqlConnection connection)
    {
        if (!Noted.TryAdd(connection, Marker))
        {
            return;
        }

        var stats = connection.RetrieveStatistics();
        if (!stats.Contains("ServerRoundtrips"))
        {
            throw new InvalidOperationException("SQL Server did not report ServerRoundtrips.");
        }

        var trips = Convert.ToInt32(stats["ServerRoundtrips"], CultureInfo.InvariantCulture);
        Add(trips);
    }

    internal sealed class Scope : IDisposable
    {
        public int RoundTrips;

        public void Dispose()
        {
            if (ReferenceEquals(Slot.Value, this))
            {
                Slot.Value = null;
            }
        }
    }
}
