using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Namespace.V1;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Namespace formundaki değerler (kullanıcının yazdığı gibi; saklama süresi <c>3d</c>, <c>36h</c> biçiminde).</summary>
public sealed record NamespaceDraft(string Name, string Retention, string Description, string OwnerEmail)
{
    /// <summary>Temporal CLI'ının varsayılanı.</summary>
    public static readonly NamespaceDraft New = new("", "3d", "", "");

    /// <summary>Sunucunun kabul ettiği en kısa saklama süresi.</summary>
    public static readonly TimeSpan MinRetention = TimeSpan.FromHours(1);

    public static NamespaceDraft Of(DescribeNamespaceResponse current)
    {
        ArgumentNullException.ThrowIfNull(current);
        return new(current.NamespaceInfo.Name, StartForm.FormatDuration(current.Config?.WorkflowExecutionRetentionTtl?.ToTimeSpan()),
            current.NamespaceInfo.Description, current.NamespaceInfo.OwnerEmail);
    }

    /// <summary>Saklama süresi; boşsa ya da sınırın altındaysa <see cref="FormatException"/>.</summary>
    public TimeSpan ParseRetention() => StartForm.ParseDuration(Retention) switch
    {
        null => throw new FormatException("Saklama süresi gerekli (ör. 3d)."),
        { } r when r < MinRetention => throw new FormatException("Saklama süresi en az 1 saat olmalı."),
        { } r => r,
    };
}

/// <summary>Namespace ve search attribute işlemlerinin hata açıklaması.</summary>
public static class NamespaceOpText
{
    public static (string Title, string Detail) Explain(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.NotFound => ("Namespace bulunamadı", "Silinmiş olabilir; sayfayı yenileyin."),
            StatusCode.AlreadyExists => ("Bu ad kullanılıyor", "Aynı adda bir namespace var; başka bir ad seçin."),
            StatusCode.InvalidArgument or StatusCode.FailedPrecondition => ("Sunucu isteği reddetti", UiErrors.Of(e)),
            // Yakın zamanda silinen ad ve eşzamanlı değişiklik de bu kodla gelir: metin saklanmamalı.
            StatusCode.Unavailable when e.Status.Detail.StartsWith("Namespace ", StringComparison.Ordinal) => ("Şu an yapılamaz", e.Status.Detail),
            _ => ("İşlem yapılamadı", UiErrors.Of(e)),
        };
    }
}

public sealed partial class SeyirApi
{
    /// <summary>Formda seçilebilen search attribute tipleri.</summary>
    public static readonly IReadOnlyList<(IndexedValueType Type, string Label)> SearchAttributeTypes =
    [
        (IndexedValueType.Keyword, "Keyword (tam eşleşen metin)"),
        (IndexedValueType.KeywordList, "KeywordList (metin listesi)"),
        (IndexedValueType.Text, "Text (kelime aranan metin)"),
        (IndexedValueType.Int, "Int (tam sayı)"),
        (IndexedValueType.Double, "Double (ondalıklı sayı)"),
        (IndexedValueType.Bool, "Bool (doğru ya da yanlış)"),
        (IndexedValueType.Datetime, "Datetime (zaman)"),
    ];

    /// <summary>Temporal: RegisterNamespace. Geçersiz süre <see cref="FormatException"/>.</summary>
    public async Task RegisterNamespaceAsync(NamespaceDraft draft, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(draft);
        await workflows.RegisterNamespaceAsync(new RegisterNamespaceRequest
        {
            Namespace = draft.Name.Trim(),
            Description = draft.Description.Trim(),
            OwnerEmail = draft.OwnerEmail.Trim(),
            WorkflowExecutionRetentionPeriod = Duration.FromTimeSpan(draft.ParseRetention()),
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: UpdateNamespace. Yalnızca <paramref name="current"/>'dan farklı alanlar gönderilir: başkasının arada yaptığı
    /// değişiklik geri alınmaz. Boş açıklama ve e-posta sunucuda "değiştirme" demektir.
    /// </summary>
    public async Task UpdateNamespaceAsync(NamespaceDraft current, NamespaceDraft draft, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(current);
        ArgumentNullException.ThrowIfNull(draft);
        var request = new UpdateNamespaceRequest { Namespace = current.Name, UpdateInfo = new UpdateNamespaceInfo() };
        if (draft.Description.Trim() != current.Description)
        {
            request.UpdateInfo.Description = draft.Description.Trim();
        }
        if (draft.OwnerEmail.Trim() != current.OwnerEmail)
        {
            request.UpdateInfo.OwnerEmail = draft.OwnerEmail.Trim();
        }
        if (draft.Retention.Trim() != current.Retention)
        {
            request.Config = new NamespaceConfig { WorkflowExecutionRetentionTtl = Duration.FromTimeSpan(draft.ParseRetention()) };
        }
        await workflows.UpdateNamespaceAsync(request, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: OperatorService.DeleteNamespace. Kimlikle silinir: ad bu arada başka bir namespace'e geçtiyse ona dokunulmaz.
    /// </summary>
    public async Task DeleteNamespaceAsync(string namespaceId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentException.ThrowIfNullOrEmpty(namespaceId);
        await Operators.DeleteNamespaceAsync(new DeleteNamespaceRequest { NamespaceId = namespaceId }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: OperatorService.AddSearchAttributes (tek alan).</summary>
    public async Task AddSearchAttributeAsync(string ns, string name, IndexedValueType type, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(name);
        await Operators.AddSearchAttributesAsync(new AddSearchAttributesRequest { Namespace = ns, SearchAttributes = { [name.Trim()] = type } },
            deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: OperatorService.RemoveSearchAttributes (tek alan).</summary>
    public async Task RemoveSearchAttributeAsync(string ns, string name, CancellationToken ct)
    {
        RequireWritable();
        await Operators.RemoveSearchAttributesAsync(new RemoveSearchAttributesRequest { Namespace = ns, SearchAttributes = { name } },
            deadline: Deadline, cancellationToken: ct);
    }
}
