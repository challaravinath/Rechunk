namespace Rechunk.Chaos;

/// <summary>Reads and forwards the wrapping key through environment variables only.</summary>
internal static class WorkerWrappingKey
{
    /// <summary>Environment variable name to emit, or null when this run has no wrapping key.</summary>
    public static string? EnvironmentName(ChaosStoreConfig store, string? configured)
    {
        if (store.WrappingKey is null)
        {
            return configured;
        }

        return string.IsNullOrWhiteSpace(configured)
            ? ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable
            : configured;
    }

    /// <summary>Reads a 32-byte wrapping key from hex in the named environment variable.</summary>
    public static byte[]? Read(string? wrappingEnv, Func<string, string?> environment)
    {
        if (wrappingEnv is null)
        {
            return null;
        }

        var hex = environment(wrappingEnv);
        if (string.IsNullOrWhiteSpace(hex))
        {
            throw new ArgumentException("The wrapping key is missing. Set the wrapping key environment variable.");
        }

        try
        {
            var bytes = Convert.FromHexString(hex);
            if (bytes.Length != ScopeKey.MaterialLength)
            {
                throw new ArgumentException("The wrapping key has to be 32 bytes.");
            }

            return bytes;
        }
        catch (FormatException)
        {
            throw new ArgumentException("The wrapping key has to be hex.");
        }
    }

    /// <summary>Child-process environment with the connection string and, when set, the wrapping key.</summary>
    public static Dictionary<string, string> ProcessEnvironment(ChaosStoreConfig store)
    {
        var environment = new Dictionary<string, string>
        {
            [WorkerCommandOptions.DefaultConnectionEnvironmentVariable] = store.ConnectionString,
        };
        if (store.WrappingKey is { } wrappingKey)
        {
            environment[ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable] = Convert.ToHexString(wrappingKey);
        }

        return environment;
    }
}
