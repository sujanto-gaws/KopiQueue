using KopiQueue.TestInfrastructure;

// The test databases are dropped after the last test, not while other classes still run (see DeferredDatabaseDrops).
[assembly: AssemblyFixture(typeof(DeferredDatabaseDrops))]
