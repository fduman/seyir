global using static Seyir.Persistence.Conformance.TestCancellation;

namespace Seyir.Persistence.Conformance;

/// <summary>Test iptal belirteci: xunit testin zaman aşımı ya da iptalinde bekleyen işleri durdurur.</summary>
internal static class TestCancellation
{
    public static CancellationToken Ct => TestContext.Current.CancellationToken;
}
