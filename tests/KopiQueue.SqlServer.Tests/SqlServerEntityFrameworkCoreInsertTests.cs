using System.Data.Common;
using KopiQueue.TestInfrastructure.Integration;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;

namespace KopiQueue.SqlServer.Tests;

/// <summary>The shared EF Core insert suite with the SQL Server EF Core provider (plan task 1.9: FR-INS-03).</summary>
public sealed class SqlServerEntityFrameworkCoreInsertTests(SqlServerIntegrationFixture db)
    : EntityFrameworkCoreInsertTests<SqlServerIntegrationFixture>(db), IClassFixture<SqlServerIntegrationFixture>
{
    private readonly SqlServerIntegrationFixture _db = db;

    /// <inheritdoc />
    protected override DbConnection CreateConnection() => new SqlConnection(_db.ConnectionString);

    /// <inheritdoc />
    protected override void UseProvider(DbContextOptionsBuilder builder, DbConnection connection, bool contextOwnsConnection) =>
        builder.UseSqlServer(connection, contextOwnsConnection);
}
