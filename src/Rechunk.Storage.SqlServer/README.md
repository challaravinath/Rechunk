# Rechunk.Storage.SqlServer

Fingerprints, document revisions, dead letters, the audit log, the subject index and wrapped scope keys in SQL Server or Azure SQL. The first call creates the tables in the `rechunk` schema. Set `CreateTables` to false and run [docs/sqlserver-schema.sql](../../docs/sqlserver-schema.sql) yourself when a DBA owns the database.

```csharp
using Rechunk.Storage.SqlServer;

services.AddRechunk(options =>
    {
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
    })
    .AddRechunkSqlServer(connectionString);
```

A connection factory is there for Entra token auth. Pass the open connection back. The library disposes it when the call finishes.

```csharp
builder.AddRechunkSqlServer(options =>
{
    options.ConnectionFactory = async ct =>
    {
        var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        return connection;
    };
});
```

Each store can live in a different place. These methods each replace only their own store:

- `AddSqlServerFingerprints`
- `AddSqlServerRevisions`
- `AddSqlServerDeadLetters`
- `AddSqlServerAudit` (the log and the outbox)
- `AddSqlServerSubjects`
- `AddSqlServerWrappedKeys`

The tables do not reference each other, so one of them can stay on SQLite, Redis or memory. A subject row does not require a fingerprint row, and a wrapped key does not require anything else.

A claim locks the exact hash row. A claim batch and an exact commit batch lock every scope they touch, in scope name order, then every exact row, in hash order, and write the accepted rows in one command per chunk. If a row fails, the rows already decided stay committed and later rows are not started. A band lookup reads every key list in the chunk in one statement. A revision commit locks the document, then the chunk rows it changes, in chunk name order. Linking or unlinking subjects locks that one chunk. An audit append and a dead letter write lock the one id they change.

The subject index stores the keyed id, not the value it was made from. The wrapped key table stores ciphertext. The wrapping key is not a column. The audit table stores the event as JSON and has no column for chunk text.

Depends on the Rechunk package.

https://github.com/challaravinath/Rechunk
