namespace Seyir.Core.Visibility;

/// <summary>
/// Görünürlük sorgusu çevrilemedi (Temporal: query.ConverterError). Mesaj Temporal'ınkiyle aynı biçimde; gRPC'ye
/// <c>InvalidArgument</c> ve <c>invalid query: </c> önekiyle döner.
/// </summary>
public sealed class VisibilityQueryException : Exception
{
    public const string Malformed = "malformed SQL query";
    public const string NotSupported = "operation is not supported";
    public const string InvalidExpression = "invalid expression";
    public const string InvalidSearchAttribute = "invalid search attribute";

    public VisibilityQueryException(string message)
        : base(message)
    {
    }

    public VisibilityQueryException()
    {
    }

    public VisibilityQueryException(string message, Exception inner)
        : base(message, inner)
    {
    }
}
