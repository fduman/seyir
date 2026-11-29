using System.Globalization;
using System.Text;

namespace Seyir.Core.Visibility;

/// <summary>Görünürlük sorgusunun çözümlenmemiş ağacı (Temporal: sqlparser'ın WHERE/GROUP BY/ORDER BY ifadeleri).</summary>
internal abstract record QExpr;

internal sealed record QAnd(QExpr Left, QExpr Right) : QExpr;

internal sealed record QOr(QExpr Left, QExpr Right) : QExpr;

internal sealed record QNot(QExpr Inner) : QExpr;

/// <summary>Operatör: =, !=, &lt;, &lt;=, &gt;, &gt;=, in, not in, starts_with, not starts_with, like, not like.</summary>
internal sealed record QCompare(QOperand Left, string Operator, QValue Right) : QExpr;

internal sealed record QRange(QOperand Left, QValue From, QValue To, bool Negated) : QExpr;

internal sealed record QIs(QOperand Left, bool NotNull) : QExpr;

/// <summary>Yalnızca bir sütun adı (eksik ifade) ya da sol tarafı sütun olmayan karşılaştırma.</summary>
internal sealed record QBare(QOperand Operand) : QExpr;

internal abstract record QOperand;

internal sealed record QColumn(string Name) : QOperand;

/// <summary>Sol tarafta sütun yerine değer (Temporal: "must be a column name").</summary>
internal sealed record QNotColumn(QValue Value) : QOperand;

internal abstract record QValue;

internal sealed record QString(string Value) : QValue;

/// <summary>Sayı metni (işaretsiz); <see cref="IsFloat"/>: ondalık ya da üslü.</summary>
internal sealed record QNumber(string Text, bool IsFloat) : QValue;

internal sealed record QBool(bool Value) : QValue;

internal sealed record QTuple(IReadOnlyList<QValue> Items) : QValue;

internal sealed record QUnary(char Operator, QValue Inner) : QValue;

internal sealed record QBinary(QValue Left, char Operator, QValue Right) : QValue;

internal sealed record QFunction(string Name, IReadOnlyList<QValue> Arguments) : QValue;

internal sealed record QColumnValue(string Name) : QValue;

internal sealed record QOrder(string Column, bool Descending);

internal sealed record QQuery(QExpr? Where, IReadOnlyList<string> GroupBy, IReadOnlyList<QOrder> OrderBy, bool HasLimit);

/// <summary>
/// Görünürlük sorgu dili ayrıştırıcısı: Temporal'ın kullandığı MySQL alt kümesi (WHERE ifadesi, GROUP BY, ORDER BY,
/// LIMIT). Anahtar sözcükler büyük/küçük harf duyarsız; sütun adları duyarlı. Metinler tek ya da çift tırnaklı, MySQL
/// kaçışlarıyla (<c>''</c>, <c>\n</c>, <c>\\</c> ...). Öncelik: OR &lt; AND &lt; NOT &lt; karşılaştırma.
/// </summary>
internal sealed class QueryParser
{
    /// <summary>Sorgu metninin en çok uzunluğu (karakter).</summary>
    public const int MaxLength = 32 * 1024;

    /// <summary>İç içe ifade (parantez, NOT, tekli işaret, demet, fonksiyon) derinliği sınırı; özyineleme yığını taşmasın.</summary>
    public const int MaxDepth = 64;

    /// <summary>Koşul (karşılaştırma) sayısı sınırı: sol derin AND/OR zinciri çevirici ve SQL derinliğini (SQLite 1000) aşmasın.</summary>
    public const int MaxConditions = 500;

    /// <summary>Demetlerdeki toplam değer sayısı sınırı (parametre sayısı).</summary>
    public const int MaxValues = 1000;

    private readonly List<Token> _tokens;
    private int _pos;
    private int _depth;
    private int _conditions;
    private int _values;

    private enum Kind
    {
        Identifier,
        Keyword,
        String,
        Number,
        Symbol,
        End,
    }

    private readonly record struct Token(Kind Kind, string Text, int Position, bool Float = false);

    private static readonly HashSet<string> Keywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "and", "or", "not", "in", "between", "is", "null", "true", "false", "starts_with", "like", "order", "group", "by",
        "limit", "asc", "desc", "escape", "select", "from", "where",
    };

    private QueryParser(List<Token> tokens) => _tokens = tokens;

    public static QQuery Parse(string query)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (query.Length > MaxLength)
        {
            throw TooComplex($"longer than {MaxLength} characters");
        }
        var parser = new QueryParser(Tokenize(query));
        return parser.ParseQuery();
    }

    private QQuery ParseQuery()
    {
        QExpr? where = null;
        if (!IsKeyword("order") && !IsKeyword("group") && Peek.Kind != Kind.End)
        {
            where = ParseOr();
        }
        var groupBy = new List<string>();
        var orderBy = new List<QOrder>();
        bool limit = false;
        if (TryKeyword("group"))
        {
            ExpectKeyword("by");
            do
            {
                groupBy.Add(ExpectIdentifier());
            }
            while (TrySymbol(","));
        }
        if (TryKeyword("order"))
        {
            ExpectKeyword("by");
            do
            {
                string column = ExpectIdentifier();
                bool desc = TryKeyword("desc");
                if (!desc)
                {
                    TryKeyword("asc");
                }
                orderBy.Add(new QOrder(column, desc));
            }
            while (TrySymbol(","));
        }
        if (TryKeyword("limit"))
        {
            limit = true;
            if (Peek.Kind != Kind.Number)
            {
                throw Syntax();
            }
            _pos++;
        }
        if (Peek.Kind != Kind.End)
        {
            throw Syntax();
        }
        return new QQuery(where, groupBy, orderBy, limit);
    }

    private QExpr ParseOr()
    {
        var left = ParseAnd();
        while (TryKeyword("or"))
        {
            left = new QOr(left, ParseAnd());
        }
        return left;
    }

    private QExpr ParseAnd()
    {
        var left = ParseNot();
        while (TryKeyword("and"))
        {
            left = new QAnd(left, ParseNot());
        }
        return left;
    }

    private QExpr ParseNot()
    {
        if (TryKeyword("not"))
        {
            Enter();
            var inner = ParseNot();
            _depth--;
            return new QNot(inner);
        }
        return ParsePredicate();
    }

    private QExpr ParsePredicate()
    {
        if (TrySymbol("("))
        {
            Enter();
            var inner = ParseOr();
            ExpectSymbol(")");
            _depth--;
            return inner;
        }
        if (++_conditions > MaxConditions)
        {
            throw TooComplex($"more than {MaxConditions} conditions");
        }
        QOperand left = Peek.Kind == Kind.Identifier && _tokens[_pos + 1] is not { Kind: Kind.Symbol, Text: "(" }
            ? new QColumn(Next().Text)
            : new QNotColumn(ParseValue());

        if (Peek.Kind == Kind.Symbol && Peek.Text is "=" or "!=" or "<>" or "<" or "<=" or ">" or ">=")
        {
            string op = Next().Text == "<>" ? "!=" : _tokens[_pos - 1].Text;
            return new QCompare(left, op, ParseValue());
        }
        bool negated = TryKeyword("not");
        if (TryKeyword("in"))
        {
            return new QCompare(left, negated ? "not in" : "in", ParseTuple());
        }
        if (TryKeyword("between"))
        {
            var from = ParseValue();
            ExpectKeyword("and");
            return new QRange(left, from, ParseValue(), negated);
        }
        if (TryKeyword("starts_with"))
        {
            return new QCompare(left, negated ? "not starts_with" : "starts_with", ParseValue());
        }
        if (TryKeyword("like"))
        {
            var value = ParseValue();
            if (TryKeyword("escape"))
            {
                ParseValue();
            }
            return new QCompare(left, negated ? "not like" : "like", value);
        }
        if (negated)
        {
            throw Syntax();
        }
        if (TryKeyword("is"))
        {
            bool not = TryKeyword("not");
            ExpectKeyword("null");
            return new QIs(left, not);
        }
        return new QBare(left);
    }

    private QTuple ParseTuple()
    {
        ExpectSymbol("(");
        if (IsKeyword("select"))
        {
            throw new VisibilityQueryException($"{VisibilityQueryException.InvalidExpression}: unexpected value type *sqlparser.Subquery");
        }
        Enter();
        var items = new List<QValue>();
        do
        {
            if (++_values > MaxValues)
            {
                throw TooComplex($"more than {MaxValues} values");
            }
            items.Add(ParseValue());
        }
        while (TrySymbol(","));
        ExpectSymbol(")");
        _depth--;
        return new QTuple(items);
    }

    /// <summary>Toplama/çıkarma (yalnızca NOW() ifadelerinde anlamlı; çözümleyici denetler).</summary>
    private QValue ParseValue()
    {
        var left = ParseUnary();
        while (Peek.Kind == Kind.Symbol && Peek.Text is "+" or "-")
        {
            char op = Next().Text[0];
            if (++_values > MaxValues)
            {
                throw TooComplex($"more than {MaxValues} values");
            }
            left = new QBinary(left, op, ParseUnary());
        }
        return left;
    }

    private QValue ParseUnary()
    {
        if (Peek.Kind == Kind.Symbol && Peek.Text is "+" or "-" or "~")
        {
            char op = Next().Text[0];
            Enter();
            var inner = ParseUnary();
            _depth--;
            return new QUnary(op, inner);
        }
        return ParsePrimary();
    }

    private QValue ParsePrimary()
    {
        var t = Peek;
        switch (t.Kind)
        {
            case Kind.String:
                _pos++;
                return new QString(t.Text);
            case Kind.Number:
                _pos++;
                return new QNumber(t.Text, t.Float);
            case Kind.Keyword when t.Text.Equals("true", StringComparison.OrdinalIgnoreCase):
                _pos++;
                return new QBool(true);
            case Kind.Keyword when t.Text.Equals("false", StringComparison.OrdinalIgnoreCase):
                _pos++;
                return new QBool(false);
            case Kind.Identifier:
                _pos++;
                if (TrySymbol("("))
                {
                    Enter();
                    var args = new List<QValue>();
                    if (!TrySymbol(")"))
                    {
                        do
                        {
                            args.Add(ParseValue());
                        }
                        while (TrySymbol(","));
                        ExpectSymbol(")");
                    }
                    _depth--;
                    return new QFunction(t.Text, args);
                }
                return new QColumnValue(t.Text);
            case Kind.Symbol when t.Text == "(":
                return ParseTuple();
            default:
                throw Syntax();
        }
    }

    private void Enter()
    {
        if (++_depth > MaxDepth)
        {
            throw TooComplex($"nested deeper than {MaxDepth} levels");
        }
    }

    private static VisibilityQueryException TooComplex(string detail) =>
        new($"{VisibilityQueryException.InvalidExpression}: query is too complex ({detail})");

    private Token Peek => _tokens[_pos];

    private Token Next() => _tokens[_pos++];

    private bool IsKeyword(string keyword) => Peek.Kind == Kind.Keyword && Peek.Text.Equals(keyword, StringComparison.OrdinalIgnoreCase);

    private bool TryKeyword(string keyword)
    {
        if (!IsKeyword(keyword))
        {
            return false;
        }
        _pos++;
        return true;
    }

    private void ExpectKeyword(string keyword)
    {
        if (!TryKeyword(keyword))
        {
            throw Syntax();
        }
    }

    private bool TrySymbol(string symbol)
    {
        if (Peek.Kind != Kind.Symbol || Peek.Text != symbol)
        {
            return false;
        }
        _pos++;
        return true;
    }

    private void ExpectSymbol(string symbol)
    {
        if (!TrySymbol(symbol))
        {
            throw Syntax();
        }
    }

    private string ExpectIdentifier() => Peek.Kind == Kind.Identifier ? Next().Text : throw Syntax();

    private VisibilityQueryException Syntax()
    {
        var t = Peek;
        string near = t.Kind == Kind.End ? "end of input" : $"'{t.Text}'";
        return new VisibilityQueryException($"{VisibilityQueryException.Malformed}: syntax error at position {t.Position + 1} near {near}");
    }

    private static List<Token> Tokenize(string s)
    {
        var tokens = new List<Token>();
        int i = 0;
        while (i < s.Length)
        {
            char c = s[i];
            if (char.IsWhiteSpace(c))
            {
                i++;
                continue;
            }
            int start = i;
            if (char.IsLetter(c) || c == '_')
            {
                while (i < s.Length && (char.IsLetterOrDigit(s[i]) || s[i] == '_'))
                {
                    i++;
                }
                string word = s[start..i];
                tokens.Add(new Token(Keywords.Contains(word) ? Kind.Keyword : Kind.Identifier, word, start));
                continue;
            }
            if (c == '`')
            {
                int end = s.IndexOf('`', i + 1);
                if (end < 0)
                {
                    throw Unterminated(start);
                }
                tokens.Add(new Token(Kind.Identifier, s[(i + 1)..end], start));
                i = end + 1;
                continue;
            }
            if (c is '\'' or '"')
            {
                tokens.Add(new Token(Kind.String, ReadString(s, ref i), start));
                continue;
            }
            if (char.IsDigit(c) || (c == '.' && i + 1 < s.Length && char.IsDigit(s[i + 1])))
            {
                bool isFloat = false;
                while (i < s.Length && char.IsDigit(s[i]))
                {
                    i++;
                }
                if (i < s.Length && s[i] == '.')
                {
                    isFloat = true;
                    i++;
                    while (i < s.Length && char.IsDigit(s[i]))
                    {
                        i++;
                    }
                }
                if (i < s.Length && s[i] is 'e' or 'E')
                {
                    int exp = i + 1;
                    if (exp < s.Length && s[exp] is '+' or '-')
                    {
                        exp++;
                    }
                    if (exp < s.Length && char.IsDigit(s[exp]))
                    {
                        isFloat = true;
                        i = exp;
                        while (i < s.Length && char.IsDigit(s[i]))
                        {
                            i++;
                        }
                    }
                }
                if (i < s.Length && (char.IsLetter(s[i]) || s[i] == '_'))
                {
                    throw new VisibilityQueryException($"{VisibilityQueryException.Malformed}: syntax error at position {i + 1} near '{s[start..(i + 1)]}'");
                }
                tokens.Add(new Token(Kind.Number, s[start..i], start, isFloat));
                continue;
            }
            string two = i + 1 < s.Length ? s.Substring(i, 2) : "";
            if (two is "!=" or "<>" or "<=" or ">=")
            {
                tokens.Add(new Token(Kind.Symbol, two, start));
                i += 2;
                continue;
            }
            if (c is '=' or '<' or '>' or '(' or ')' or ',' or '+' or '-' or '~' or '*')
            {
                tokens.Add(new Token(Kind.Symbol, c.ToString(), start));
                i++;
                continue;
            }
            throw new VisibilityQueryException($"{VisibilityQueryException.Malformed}: syntax error at position {start + 1} near '{c}'");
        }
        tokens.Add(new Token(Kind.End, "", s.Length));
        return tokens;
    }

    private static string ReadString(string s, ref int i)
    {
        char quote = s[i];
        int start = i;
        var sb = new StringBuilder();
        i++;
        while (true)
        {
            if (i >= s.Length)
            {
                throw Unterminated(start);
            }
            char c = s[i];
            if (c == quote)
            {
                if (i + 1 < s.Length && s[i + 1] == quote)
                {
                    sb.Append(quote);
                    i += 2;
                    continue;
                }
                i++;
                return sb.ToString();
            }
            if (c == '\\' && i + 1 < s.Length)
            {
                char e = s[i + 1];
                sb.Append(e switch
                {
                    'n' => "\n",
                    't' => "\t",
                    'r' => "\r",
                    'b' => "\b",
                    '0' => "\0",
                    'Z' => "\u001a",
                    '%' => "\\%", // MySQL: \% ve \_ ters bölüyle kalır
                    '_' => "\\_",
                    _ => e.ToString(CultureInfo.InvariantCulture),
                });
                i += 2;
                continue;
            }
            sb.Append(c);
            i++;
        }
    }

    private static VisibilityQueryException Unterminated(int position) =>
        new($"{VisibilityQueryException.Malformed}: syntax error at position {position + 1} near unterminated literal");
}
