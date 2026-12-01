using Seyir.Core.Ports;
using Temporalio.Api.Enums.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>Görünürlük sütun tipi ile Temporal'ın IndexedValueType'ı arasında çeviri.</summary>
internal static class IndexedTypes
{
    public static IndexedValueType Of(CatalogValueType type) => type switch
    {
        CatalogValueType.Keyword or CatalogValueType.RunId => IndexedValueType.Keyword,
        CatalogValueType.KeywordList => IndexedValueType.KeywordList,
        CatalogValueType.Text => IndexedValueType.Text,
        CatalogValueType.Int => IndexedValueType.Int,
        CatalogValueType.Double => IndexedValueType.Double,
        CatalogValueType.Bool => IndexedValueType.Bool,
        _ => IndexedValueType.Datetime,
    };

    public static CatalogValueType? From(IndexedValueType type) => type switch
    {
        IndexedValueType.Keyword => CatalogValueType.Keyword,
        IndexedValueType.KeywordList => CatalogValueType.KeywordList,
        IndexedValueType.Text => CatalogValueType.Text,
        IndexedValueType.Int => CatalogValueType.Int,
        IndexedValueType.Double => CatalogValueType.Double,
        IndexedValueType.Bool => CatalogValueType.Bool,
        IndexedValueType.Datetime => CatalogValueType.Datetime,
        _ => null,
    };
}
