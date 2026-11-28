global using static Seyir.Sdk.Tests.TestCancellation;

namespace Seyir.Sdk.Tests;

/// <summary>Test iptal belirteci: xunit testin zaman aşımı ya da iptalinde bekleyen işleri durdurur.</summary>
internal static class TestCancellation
{
    public static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    /// SDK çağrılarının çoğu test belirtecini almaz; asılı kalan bir çağrı testi sonsuza dek tutmasın diye gövde
    /// süre sınırıyla beklenir (aşılırsa TimeoutException: test başarısız olur, asılı kalmaz).
    /// </summary>
    public static Task Within(Func<Task> body, int seconds = 120) => body().WaitAsync(TimeSpan.FromSeconds(seconds), Ct);
}
