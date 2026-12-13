using System.Data.Common;
using KopiQueue.EntityFrameworkCore;
using KopiQueue.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Inserting jobs in a <see cref="DbContext"/>'s transaction, with the driver's EF Core provider (plan task 1.9:
/// FR-INS-03, for both the Npgsql and the SQL Server providers).
/// </summary>
public abstract class EntityFrameworkCoreInsertTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>A new, closed connection to the fixture's database.</summary>
    protected abstract DbConnection CreateConnection();

    /// <summary>Configures <paramref name="builder"/> for the driver's EF Core provider on <paramref name="connection"/>.</summary>
    protected abstract void UseProvider(DbContextOptionsBuilder builder, DbConnection connection, bool contextOwnsConnection);

    [Fact]
    public async Task Jobs_commit_with_the_contexts_changes()
    {
        await using var shop = await ShopAsync();
        await using var context = shop.Context();

        await using (var tx = await context.Database.BeginTransactionAsync(Ct))
        {
            context.Orders.Add(new Order { Id = 1, Email = "a@example.com" });
            await context.SaveChangesAsync(Ct);
            var result = await shop.Client.InsertAsync(new ConfirmArgs(1), context, new InsertOptions { Queue = "email" }, Ct);
            Assert.Equal(0, await shop.JobCountAsync()); // not visible outside the transaction yet
            Assert.Equal(("confirm_order", "email"), (result.Job.Kind, result.Job.Queue));
            await tx.CommitAsync(Ct);
        }

        Assert.Equal(1, await shop.JobCountAsync());
        Assert.Equal(1, await shop.OrderCountAsync());
    }

    [Fact]
    public async Task Jobs_roll_back_with_the_contexts_changes()
    {
        await using var shop = await ShopAsync();
        await using var context = shop.Context();

        await using (var tx = await context.Database.BeginTransactionAsync(Ct))
        {
            context.Orders.Add(new Order { Id = 2, Email = "b@example.com" });
            await context.SaveChangesAsync(Ct);
            await shop.Client.InsertAsync(new ConfirmArgs(2), context, cancellationToken: Ct);
            await shop.Client.InsertManyAsync([new(new ConfirmArgs(3)), new(new ConfirmArgs(4))], context, Ct);
            Assert.Equal(5, await shop.Client.InsertManyFastAsync(Enumerable.Range(10, 5).Select(i => new InsertRequest(new ConfirmArgs(i))), context, Ct));
            await tx.RollbackAsync(Ct);
        }

        Assert.Equal(0, await shop.JobCountAsync());
        Assert.Equal(0, await shop.OrderCountAsync());
    }

    [Fact]
    public async Task Bulk_inserts_commit_with_the_context()
    {
        await using var shop = await ShopAsync();
        await using var context = shop.Context();

        await using (var tx = await context.Database.BeginTransactionAsync(Ct))
        {
            var results = await shop.Client.InsertManyAsync([new(new ConfirmArgs(1)), new(new ConfirmArgs(2))], context, Ct);
            var count = await shop.Client.InsertManyFastAsync([new(new ConfirmArgs(3))], context, Ct);
            Assert.Equal((2, 1L), (results.Count, count));
            await tx.CommitAsync(Ct);
        }

        Assert.Equal(3, await shop.JobCountAsync());
    }

    [Fact]
    public async Task A_transaction_shared_with_UseTransaction_is_used()
    {
        await using var shop = await ShopAsync();
        await using var connection = CreateConnection();
        await connection.OpenAsync(Ct);
        await using var tx = await connection.BeginTransactionAsync(Ct);
        await using var context = shop.Context(connection, contextOwnsConnection: false);

        await context.Database.UseTransactionAsync(tx, Ct);
        context.Orders.Add(new Order { Id = 5, Email = "e@example.com" });
        await context.SaveChangesAsync(Ct);
        await shop.Client.InsertAsync(new ConfirmArgs(5), context, cancellationToken: Ct);
        await tx.CommitAsync(Ct);

        Assert.Equal(1, await shop.JobCountAsync());
        Assert.Equal(1, await shop.OrderCountAsync());
    }

    [Fact]
    public async Task A_context_without_a_transaction_is_rejected_and_nothing_is_inserted()
    {
        await using var shop = await ShopAsync();
        await using var context = shop.Context();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => shop.Client.InsertAsync(new ConfirmArgs(1), context, cancellationToken: Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => shop.Client.InsertManyAsync([new(new ConfirmArgs(1))], context, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => shop.Client.InsertManyFastAsync([new(new ConfirmArgs(1))], context, Ct));

        Assert.Contains("no current transaction", ex.Message, StringComparison.Ordinal);
        Assert.Equal(0, await shop.JobCountAsync());
        await Assert.ThrowsAsync<ArgumentNullException>(() => shop.Client.InsertAsync(new ConfirmArgs(1), (DbContext)null!, cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => ((IKopiClient)null!).InsertAsync(new ConfirmArgs(1), context, cancellationToken: Ct));
    }

    [Fact]
    public async Task A_fake_client_records_the_contexts_transaction()
    {
        await using var shop = await ShopAsync();
        await using var context = shop.Context();
        var fake = new FakeKopiClient();

        await using var tx = await context.Database.BeginTransactionAsync(Ct);
        await fake.InsertAsync(new ConfirmArgs(1), context, cancellationToken: Ct);
        await fake.InsertManyAsync([new(new ConfirmArgs(2))], context, Ct);
        await fake.InsertManyFastAsync([new(new ConfirmArgs(3))], context, Ct);
        await tx.CommitAsync(Ct);

        Assert.Equal(3, fake.Inserted.Count);
        Assert.All(fake.Inserted, i => Assert.Same(tx.GetDbTransaction(), i.Transaction));
        Assert.Equal(0, await shop.JobCountAsync());
    }

    /// <summary>A migrated schema with an <c>orders</c> table, and a client on it.</summary>
    private async Task<Shop> ShopAsync()
    {
        var schema = await db.CreateSchemaAsync(Ct);
        try
        {
            await using var connection = CreateConnection();
            await connection.OpenAsync(Ct);
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = $"CREATE TABLE {schema.Name}.orders (id int PRIMARY KEY, email varchar(100) NOT NULL)";
            await cmd.ExecuteNonQueryAsync(Ct);
            return new Shop(this, schema);
        }
        catch
        {
            await schema.DisposeAsync();
            throw;
        }
    }

    [JobKind("confirm_order")]
    private sealed record ConfirmArgs(int OrderId) : IJobArgs;

    private sealed class Order
    {
        public int Id { get; set; }

        public required string Email { get; set; }
    }

    /// <summary>A shop's orders, in the schema the options name.</summary>
    private sealed class ShopContext(DbContextOptions<ShopContext> options, string schema) : DbContext(options)
    {
        public string Schema { get; } = schema;

        public DbSet<Order> Orders => Set<Order>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.HasDefaultSchema(Schema);
            modelBuilder.Entity<Order>(e =>
            {
                e.ToTable("orders");
                e.Property(o => o.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(o => o.Email).HasColumnName("email");
            });
        }
    }

    /// <summary>EF Core caches a context type's model, so the cache key includes the schema each test's model names.</summary>
    private sealed class SchemaModelCacheKeyFactory : IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) => (context.GetType(), ((ShopContext)context).Schema, designTime);
    }

    private sealed class Shop(EntityFrameworkCoreInsertTests<TFixture> tests, IntegrationSchema schema) : IAsyncDisposable
    {
        public KopiClient Client { get; } = new(schema.Driver);

        public ShopContext Context() => Context(tests.CreateConnection(), contextOwnsConnection: true);

        public ShopContext Context(DbConnection connection, bool contextOwnsConnection)
        {
            var builder = new DbContextOptionsBuilder<ShopContext>();
            tests.UseProvider(builder, connection, contextOwnsConnection);
            builder.ReplaceService<IModelCacheKeyFactory, SchemaModelCacheKeyFactory>();
            return new ShopContext(builder.Options, schema.Name);
        }

        public Task<int> JobCountAsync() => schema.CountAsync(j => j.Kind == "confirm_order", Ct);

        public async Task<int> OrderCountAsync()
        {
            await using var context = Context();
            return await context.Orders.CountAsync(Ct);
        }

        public ValueTask DisposeAsync() => schema.DisposeAsync();
    }
}
