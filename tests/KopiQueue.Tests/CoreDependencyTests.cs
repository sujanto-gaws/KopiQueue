namespace KopiQueue.Tests;

/// <summary>
/// NFR-OPS-01: the core package depends only on <c>System.*</c>, the <c>Microsoft.Extensions.*.Abstractions</c> packages,
/// <c>Microsoft.Extensions.Options</c> and Cronos, so the database clients stay in their driver packages.
/// </summary>
public sealed class CoreDependencyTests
{
    [Fact]
    public void The_core_references_only_the_allowed_assemblies()
    {
        var references = typeof(KopiClient).Assembly.GetReferencedAssemblies().Select(r => r.Name!).Order().ToList();

        var others = references.Where(name => !IsAllowed(name)).ToList();

        Assert.Contains("Cronos", references);
        Assert.True(others.Count == 0, $"The core references assemblies NFR-OPS-01 doesn't allow: {string.Join(", ", others)}.");
    }

    private static bool IsAllowed(string name) =>
        name is "System" or "Cronos" or "Microsoft.Extensions.Options"
        || name.StartsWith("System.", StringComparison.Ordinal)
        || (name.StartsWith("Microsoft.Extensions.", StringComparison.Ordinal) && name.EndsWith(".Abstractions", StringComparison.Ordinal));
}
