global using static Seyir.Engine.Tests.TestCancellation;

namespace Seyir.Engine.Tests;

/// <summary>Test iptal belirteci: xunit testin zaman aşımı ya da iptalinde bekleyen işleri durdurur.</summary>
internal static class TestCancellation
{
    public static CancellationToken Ct => TestContext.Current.CancellationToken;
}
