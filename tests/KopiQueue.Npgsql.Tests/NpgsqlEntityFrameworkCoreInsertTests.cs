using System.Data.Common;
using KopiQueue.TestInfrastructure.Integration;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace KopiQueue.Npgsql.Tests;

/// <summary>The shared EF Core insert suite with the Npgsql EF Core provider (plan task 1.9: FR-INS-03).</summary>
public sealed class NpgsqlEntityFrameworkCoreInsertTests(NpgsqlIntegrationFixture db)
    : EntityFrameworkCoreInsertTests<NpgsqlIntegrationFixture>(db), IClassFixture<NpgsqlIntegrationFixture>
{
    private readonly NpgsqlIntegrationFixture _db = db;

    /// <inheritdoc />
    protected override DbConnection CreateConnection() => _db.DataSource.CreateConnection();

    /// <inheritdoc />
    protected override void UseProvider(DbContextOptionsBuilder builder, DbConnection connection, bool contextOwnsConnection) =>
        builder.UseNpgsql(connection, contextOwnsConnection);
}
