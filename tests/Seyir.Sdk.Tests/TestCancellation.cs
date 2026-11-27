global using static Seyir.Sdk.Tests.TestCancellation;

namespace Seyir.Sdk.Tests;

/// <summary>Test iptal belirteci: xunit testin zaman aşımı ya da iptalinde bekleyen işleri durdurur.</summary>
internal static class TestCancellation
{
    public static CancellationToken Ct => TestContext.Current.CancellationToken;
}
