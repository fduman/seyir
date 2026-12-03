using System.Data.Common;
using Seyir.Server;

namespace Seyir.Sdk.Tests;

/// <summary>Geçici veritabanı hataları RPC'de Unknown değil Unavailable döner (TelemetryInterceptor).</summary>
public sealed class TransientStoreErrorTests
{
    [Fact]
    public void Transient_database_errors_are_found_also_when_wrapped()
    {
        var transient = new FakeDbException(isTransient: true);
        Assert.Same(transient, TelemetryInterceptor.TransientStoreError(transient));
        Assert.Same(transient, TelemetryInterceptor.TransientStoreError(new InvalidOperationException("sarılı", transient)));
        Assert.Null(TelemetryInterceptor.TransientStoreError(new FakeDbException(isTransient: false)));
        Assert.Null(TelemetryInterceptor.TransientStoreError(new InvalidOperationException()));
        // Durumu zaten seçilmiş RPC hatasına dokunulmaz.
        Assert.Null(TelemetryInterceptor.TransientStoreError(
            new Grpc.Core.RpcException(new Grpc.Core.Status(Grpc.Core.StatusCode.NotFound, "yok", transient))));
    }

    private sealed class FakeDbException(bool isTransient) : DbException("deneme")
    {
        public override bool IsTransient => isTransient;
    }
}
