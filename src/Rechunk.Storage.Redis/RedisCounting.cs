namespace Rechunk.Storage.Redis;

/// <summary>
/// Counts round trips while a test holds a scope. Production never starts one, so the count stays off.
/// One note is one script, or one command a single call sends on its own.
/// </summary>
internal static class RedisRoundTrips
{
    private static readonly AsyncLocal<Scope?> Slot = new();

    internal static Scope Start()
    {
        var scope = new Scope();
        Slot.Value = scope;
        return scope;
    }

    internal static void Note()
    {
        var scope = Slot.Value;
        if (scope is not null)
        {
            scope.RoundTrips++;
        }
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
