// What the user guide's examples assume but don't declare (tools/check-wiki-examples.py, #275).
//
// The script puts every C# block of docs/wiki into one project and builds it. A block can use the types its own page
// declares. Anything else it names must be here: a type in this namespace, or a member of Prelude for a variable.
// A page's own declaration of a type wins over the one here.

#pragma warning disable CA1050, CA1051, CA1707, CA1812, CA1822, CA2211, CS0649, CS1591, IDE0044, IDE1006

namespace Guide;

[JobKind("hello")]
public sealed record HelloArgs(string Name) : IJobArgs;

public sealed class HelloWorker : Worker<HelloArgs>
{
    public override Task WorkAsync(Job<HelloArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
}

[JobKind("send_email")]
public sealed record SendEmailArgs(string To, string Template) : IJobArgs;

public sealed class SendEmailWorker(IEmailSender sender) : Worker<SendEmailArgs>
{
    public override Task WorkAsync(Job<SendEmailArgs> job, CancellationToken cancellationToken) =>
        sender.SendAsync(job.Args.To, job.Args.Template, cancellationToken);
}

[JobKind("sync_customer")]
public sealed record SyncCustomerArgs(long CustomerId) : IJobArgs;

[JobKind("payment")]
public sealed record PaymentArgs(long OrderId) : IJobArgs;

[JobKind("charge")]
public sealed record ChargeArgs(long OrderId, decimal Amount) : IJobArgs;

[JobKind("import")]
public sealed record ImportArgs(string NotifyEmail) : IJobArgs;

[JobKind("ship_order")]
public sealed record ShipOrderArgs(long OrderId) : IJobArgs;

[JobKind("rebuild_index")]
public sealed record RebuildIndexArgs : IJobArgs;

public sealed class RebuildIndexWorker : Worker<RebuildIndexArgs>
{
    public override Task WorkAsync(Job<RebuildIndexArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
}

[JobKind("report")]
public sealed record ReportArgs : IJobArgs;

[JobKind("refund")]
public sealed record RefundArgs : IJobArgs;

[JobKind("audit")]
public sealed record AuditArgs : IJobArgs;

public interface IEmailSender
{
    Task SendAsync(string to, string template, CancellationToken cancellationToken);

    Task SendWelcome(string email);
}

public interface IPaymentGateway
{
    Task<string> ChargeAsync(long orderId, decimal amount, string idempotencyKey, CancellationToken cancellationToken);
}

public interface ITenantAccessor
{
    string Current { get; }
}

public interface ISearchIndex
{
    Task RebuildAsync(string index, CancellationToken cancellationToken);
}

public interface IOrderService
{
    Task PlaceAsync(Order order, NpgsqlTransaction transaction);
}

public sealed class Order
{
    public long Id { get; set; }

    public string Email { get; set; } = string.Empty;

    public DateTimeOffset? ShippedAt { get; set; }
}

public sealed class User
{
    public string Email { get; set; } = string.Empty;
}

public sealed class ShopDb(DbContextOptions<ShopDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
}

/// <summary>The variables that the examples use without declaring. Each block of statements is a method of a class
/// that derives from this one, so a block's own variable of the same name hides the one here.</summary>
public abstract class Prelude
{
    protected IKopiClient client = null!;
    protected KopiClient kopiClient = null!;
    protected HostApplicationBuilder builder = null!;
    protected KopiQueueBuilder kq = null!;
    protected string connectionString = null!;
    protected NpgsqlDataSource dataSource = null!;
    protected NpgsqlConnection connection = null!;
    protected NpgsqlTransaction transaction = null!;
    protected ShopDb db = null!;
    protected Order order = null!;
    protected User user = null!;
    protected IOrderService orders = null!;
    protected IEmailSender sender = null!;
    protected ILogger logger = null!;
    protected PeriodicJob report = null!;
    protected long jobId;
    protected CancellationToken stoppingToken;
}
