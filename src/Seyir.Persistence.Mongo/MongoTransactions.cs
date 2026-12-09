using MongoDB.Driver;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// Çok belgeli transaction çalıştırıcı. Yeniden deneme yalnızca sürücünün <c>WithTransactionAsync</c> döngüsündedir
/// (Temporal MongoDB plugin'i dersi: elle yazılan döngü, birincil değişiminde aynı yazıyı iki kez uygulayabilir).
/// Döngü <c>TransientTransactionError</c>'da (ör. WriteConflict) gövdeyi baştan çalıştırır, <c>UnknownTransactionCommitResult</c>'ta
/// yalnızca commit'i tekrarlar. Gövde koşullarını her denemede yeniden sınar; bu yüzden sonuç PostgreSQL'deki kilit
/// beklemesiyle aynıdır.
/// </summary>
/// <remarks>
/// Gövde bir koşul tutmadığında <see cref="IClientSessionHandle.AbortTransactionAsync"/> çağırıp sonucunu döndürür; sürücü
/// transaction artık açık olmadığı için commit etmez. Commit aşamasında (gövde başarıyla döndükten sonra) gelen ve
/// <c>TransientTransactionError</c> taşımayan her hata <see cref="CommitOutcomeUnknownException"/> olur: yazı işlenmiş
/// olabilir. Gövdeden gelen hatalar kesin reddir ve olduğu gibi yayılır.
/// </remarks>
internal static class MongoTransactions
{
    public static async Task<T> RunAsync<T>(
        MongoContext db,
        TransactionOptions options,
        Func<IClientSessionHandle, CancellationToken, Task<T>> body,
        CancellationToken ct)
    {
        using var session = await db.Client.StartSessionAsync(cancellationToken: ct);
        var attempt = new Attempt();
        try
        {
            return await session.WithTransactionAsync(async (s, c) =>
            {
                attempt.Committing = false;
                var result = await body(s, c);
                attempt.Committing = s.IsInTransaction;
                return result;
            }, options, ct);
        }
        catch (Exception ex) when (MongoErrors.IsTooLarge(ex))
        {
            throw new StateTooLargeException($"MongoDB rejected the write as too large: {ex.Message}");
        }
        catch (Exception ex) when (attempt.Committing && !MongoErrors.IsTransient(ex))
        {
            throw new CommitOutcomeUnknownException("MongoDB transaction commit outcome unknown.", ex);
        }
    }

    private sealed class Attempt
    {
        public bool Committing;
    }
}

/// <summary>
/// Sürücü hatalarının tek sınıflandırma tablosu (Temporal MongoDB plugin'inin ADR-013 dersi: sınıflandırma çağrı
/// yerlerine dağılırsa sapar). Store'lar kararı buradan verir.
/// </summary>
internal static class MongoErrors
{
    private const int DuplicateKeyCode = 11000;
    private const int BsonObjectTooLargeCode = 10334;
    private const int TransactionTooLargeCode = 257;
    private const int UpdatedDocumentTooLargeCode = 17419;

    /// <summary>Transaction kesin olarak işlenmedi ve baştan yeniden denenebilir (WriteConflict, seçim, NoSuchTransaction).</summary>
    public static bool IsTransient(Exception ex) =>
        ex is MongoException mongo && mongo.HasErrorLabel("TransientTransactionError");

    public static bool IsDuplicateKey(Exception ex) => ex switch
    {
        MongoWriteException w => w.WriteError?.Code == DuplicateKeyCode,
        MongoCommandException c => c.Code == DuplicateKeyCode,
        ClientBulkWriteException b => b.WriteErrors.Count > 0 && b.WriteErrors.Values.All(e => e.Code == DuplicateKeyCode),
        _ => false,
    };

    public static bool IsTooLarge(Exception ex) => ex switch
    {
        MongoCommandException c => c.Code is BsonObjectTooLargeCode or TransactionTooLargeCode or UpdatedDocumentTooLargeCode,
        MongoWriteException w => w.WriteError?.Code is BsonObjectTooLargeCode or UpdatedDocumentTooLargeCode,
        // Komutun kendisi 16 MB'ı aşarsa (ör. tek bir dev blob) sunucu bulk'ı komut hatasıyla reddeder: iç hatadadır.
        ClientBulkWriteException b => b.WriteErrors.Values.Any(e => e.Code is BsonObjectTooLargeCode or UpdatedDocumentTooLargeCode)
            || (b.InnerException is { } inner && IsTooLarge(inner)),
        _ => false,
    };
}
