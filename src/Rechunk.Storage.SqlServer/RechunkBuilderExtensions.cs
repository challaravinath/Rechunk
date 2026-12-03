using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Rechunk.Storage.SqlServer;

public static class RechunkBuilderExtensions
{
    /// <summary>
    /// Keeps fingerprints, document revisions, dead letters, the audit log, the subject index, wrapped scope keys
    /// and erasure plans in SQL Server or Azure SQL.
    /// </summary>
    public static IRechunkBuilder AddRechunkSqlServer(this IRechunkBuilder builder, string connectionString)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        return builder.AddRechunkSqlServer(options => options.ConnectionString = connectionString);
    }

    /// <summary>Same as the connection string overload, when you need a schema name, a connection factory, or both.</summary>
    public static IRechunkBuilder AddRechunkSqlServer(this IRechunkBuilder builder, Action<SqlServerStorageOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new SqlServerStorageOptions();
        configure(options);
        builder.Services.AddSingleton(options);
        builder.AddSqlServerFingerprints(options);
        builder.AddSqlServerRevisions(options);
        builder.AddSqlServerDeadLetters(options);
        builder.AddSqlServerAudit(options);
        builder.AddSqlServerSubjects(options);
        builder.AddSqlServerWrappedKeys(options);
        builder.AddSqlServerErasurePlans(options);
        return builder;
    }

    /// <summary>Fingerprints only. Revisions can stay on another store.</summary>
    public static IRechunkBuilder AddSqlServerFingerprints(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IFingerprintStore>(sp =>
        {
            var rechunk = sp.GetRequiredService<RechunkOptions>();
            rechunk.KeyProvider ??= sp.GetService<IKeyProvider>();
            return new BackedFingerprintStore(new SqlServerFingerprintBackend(options), rechunk, sp.GetService<TimeProvider>());
        }));
        return builder;
    }

    /// <summary>Document revisions only. Fingerprints can stay on another store.</summary>
    public static IRechunkBuilder AddSqlServerRevisions(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IRevisionStore>(_ => new SqlServerRevisionStore(options)));
        return builder;
    }

    /// <summary>Dead letters only. The other stores can stay where they are.</summary>
    public static IRechunkBuilder AddSqlServerDeadLetters(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IDeadLetterStore>(_ => new SqlServerDeadLetterStore(options)));
        return builder;
    }

    /// <summary>The audit log and the outbox. A failed append can be kept and sent again.</summary>
    public static IRechunkBuilder AddSqlServerAudit(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IAuditLog>(_ => new SqlServerAuditLog(options)));
        builder.Services.Replace(ServiceDescriptor.Singleton<IAuditOutbox>(_ => new SqlServerAuditOutbox(options)));
        return builder;
    }

    /// <summary>Subject links only. The value a subject id was made from is not stored.</summary>
    public static IRechunkBuilder AddSqlServerSubjects(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<ISubjectIndex>(_ => new SqlServerSubjectIndex(options)));
        return builder;
    }

    /// <summary>Erasure plans only. A restarted worker can list the unfinished ones and resume them.</summary>
    public static IRechunkBuilder AddSqlServerErasurePlans(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IErasurePlanStore>(_ => new SqlServerErasurePlanStore(options)));
        return builder;
    }

    /// <summary>Wrapped scope keys only. The wrapping key is not stored.</summary>
    public static IRechunkBuilder AddSqlServerWrappedKeys(this IRechunkBuilder builder, SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IWrappedKeyStore>(_ => new SqlServerWrappedKeyStore(options)));
        return builder;
    }
}
