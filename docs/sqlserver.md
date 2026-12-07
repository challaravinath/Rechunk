# SQL Server and Azure SQL

`Rechunk.Storage.SqlServer` keeps fingerprints, document revisions, dead letters, the audit log and its outbox, the subject index, wrapped scope keys, and erasure plans in SQL Server or Azure SQL. The package is included in 0.4.0. Erasure plans were added for 0.5.0. An existing database gains those tables the next time it is opened.

## Install

```
dotnet add package Rechunk.Storage.SqlServer
```

It is published with the other 0.4.0 packages when the v0.4.0 tag is pushed.

## The stores

`AddRechunkSqlServer` registers the stores, including erasure plans. Where `AddRechunk` already registered an in memory store, this call replaces it. Pass a connection string, or a callback when you need a schema name, `CreateTables`, or a connection factory.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Rechunk;
using Rechunk.Storage.SqlServer;

services.AddRechunk(options =>
    {
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
    })
    .AddRechunkSqlServer(connectionString);
```

The options callback is the same registration:

```csharp
services.AddRechunk()
    .AddRechunkSqlServer(options =>
    {
        options.ConnectionString = connectionString;
        options.Schema = "rechunk";
        options.CreateTables = true;
    });
```

`Schema` defaults to `rechunk`. `CreateTables` defaults to true, so the first call creates any missing tables. `MaxAttempts` defaults to 3. That count includes the first try, and it covers a transient Azure SQL error or a deadlock.

## One store at a time

These methods each take a `SqlServerStorageOptions` and replace only their own service. Construct the options yourself. `AddRechunkSqlServer` is the method that registers all of them, including erasure plans.

- `AddSqlServerFingerprints` replaces `IFingerprintStore`
- `AddSqlServerRevisions` replaces `IRevisionStore`
- `AddSqlServerDeadLetters` replaces `IDeadLetterStore`
- `AddSqlServerAudit` replaces `IAuditLog` and `IAuditOutbox`
- `AddSqlServerSubjects` replaces `ISubjectIndex`
- `AddSqlServerWrappedKeys` replaces `IWrappedKeyStore`
- `AddSqlServerErasurePlans` replaces `IErasurePlanStore`

```csharp
var sql = new SqlServerStorageOptions
{
    ConnectionString = connectionString,
};

services.AddRechunk()
    .AddRedisStorage("localhost:6379")
    .AddSqlServerAudit(sql)
    .AddSqlServerSubjects(sql);
```

Call the SQL Server method after the other store. `AddRedisStorage` and `AddSqliteStorage` replace the services they own, so a later `AddSqlServerAudit` is what leaves the audit log on SQL Server while Redis keeps the rest.

## Azure SQL

A SQL login:

```
Server=tcp:your-server.database.windows.net,1433;Initial Catalog=rechunk;User ID=rechunk_app;Password=your-password;Encrypt=True;TrustServerCertificate=False;
```

Managed identity on Azure, or the Azure CLI login on a dev machine. `Authentication=Active Directory Default` uses the identity of the process:

```
Server=tcp:your-server.database.windows.net,1433;Initial Catalog=rechunk;Authentication=Active Directory Default;Encrypt=True;
```

Pass either string to `AddRechunkSqlServer`. When the connection has to carry a token you attach yourself, set `ConnectionFactory`. Return a new open connection each time. The library disposes it when the call finishes.

```csharp
using Microsoft.Data.SqlClient;

services.AddRechunk()
    .AddRechunkSqlServer(options =>
    {
        options.ConnectionFactory = async ct =>
        {
            var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            return connection;
        };
    });
```

## A login that cannot create tables

Leave `CreateTables` on when the app login may create the schema. For a login that can only read and write, set `CreateTables` to false and run [sqlserver-schema.sql](sqlserver-schema.sql) once, as a user who can create tables. That file is the default `rechunk` schema. It is safe to run more than once, and it creates no foreign keys.

```csharp
services.AddRechunk()
    .AddRechunkSqlServer(options =>
    {
        options.ConnectionString = connectionString;
        options.CreateTables = false;
    });
```

If `Schema` is not `rechunk`, that file will not match. The script embedded in the package substitutes the schema name. Leave `CreateTables` on for a custom schema, or copy `src/Rechunk.Storage.SqlServer/Schema.sql` and replace `{{SCHEMA}}` before you run it.

## Mixing stores

The tables do not reference each other. You can mix SQL Server with Redis or SQLite: fingerprints in SQL Server and revisions in Redis, or the audit log in SQL Server and everything else in SQLite. A subject row does not need a fingerprint row in the same database. Wrapped keys keep the current row in `wrapped_key`. `RotateAsync` copies the previous row into `wrapped_key_history` before it replaces the current one. An existing database gains that table, and the erasure plan tables, the next time it is opened with `CreateTables` on, or when you run the schema script again.

Rows already stored in SQLite, Redis, or memory are not copied over. There is no migration between stores yet. A process pointed at an empty SQL Server database starts empty.

## Speed

On the 400 file dotnet/docs run, SQL Server committed each new chunk on its own and finished at 148 chunks per second. SQLite did 2,131 and Redis did 2,867 on the same machine. The dedup counts matched across the stores. The gap is those row-by-row commits. A claim batch, an exact commit batch, and a band lookup now run as their own commands. This change does not time that. The proof run is what reports it. That run was a local SQL Server developer edition, not Azure SQL. The write-up is in [benchmarks/docs-stores.md](benchmarks/docs-stores.md).
