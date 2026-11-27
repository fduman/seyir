# Seyir

.NET 10 ile yazılan, Temporal mimarisini izleyen dayanıklı iş akışı motoru (çalışma adı).
Ayrıntılı plan: "NET 10 Dayanıklı İş Akışı Motoru — Faz Planı" dokümanı.

## Durum

Faz 0 iskeleti. Derlenmedi: bu iskelet .NET SDK'sı olmayan bir ortamda yazıldı.
İlk iş: `dotnet build` ve `dotnet test`, ardından `Directory.Packages.props` sürümlerini güncel kararlı sürümlere yükseltmek.

## Katmanlar (hafifletilmiş Clean Architecture)

| Proje | Rol |
| --- | --- |
| `Seyir.Protocol` | Temporal'ın public API proto'ları (MIT): mesajlar + sunucu taban sınıfları. `eng/sync-temporal-api.sh <etiket>` ile çekilir. |
| `Seyir.Core` | Saf çekirdek: kimlikler, cell yönlendirme, kuyruk anahtarları, cell context (okuma sınırı, kira yenileme), bekleme nedenleri, store portları. Altyapı paketi yok. |
| `Seyir.Persistence` | Adapter'lar arası ortak parçalar: sürüm atlayan, checksum'lı, expand/contract migration çatısı. |
| `Seyir.Persistence.Sqlite` / `.Postgres` | Store adapter'ları ve şemalar. İlk etap: SQLite + PostgreSQL. |
| `Seyir.Cluster` | Üyelik, consistent hashing halkası (`CellRing`), cell denetleyici, yönlendirme. Orleans yok. |
| `Seyir.Features` | Dikey dilimler: Temporal API uç noktaları (Faz 1). |
| `Seyir.Observability` | Metrikler ve trace'ler (allocation'sız TagList), OTLP. |
| `Seyir.Server` | Composition root: adapter seçimi, açılışta migration, gRPC, OTel. |
| `Seyir.Ui` | Blazor UI (Faz 4). |

## Testler

- `Seyir.Core.Tests`: çekirdek kuralları; `CellContextTests` doğruluk kuralı 1 (okuma sınırı) ve 3 (kira geri çalınmaz) için.
- `Seyir.Architecture.Tests`: çekirdek, persistence ve cluster altyapı paketlerine bağlı değil.
- `Seyir.Persistence.Conformance`: her adapter'ın geçmesi gereken sözleşme (yeni adapter = `CreateStoreAsync` uygulayan tek sınıf) ve migration korumalarının testleri.
- `bench/Seyir.Benchmarks`: BenchmarkDotNet + MemoryDiagnoser; CI'da allocation bütçesi.

## Çalıştırma

```bash
dotnet test                         # SQLite ile, kurulum gerekmez
dotnet run --project src/Seyir.Server   # Seyir:Store=sqlite varsayılan
dotnet run -c Release --project bench/Seyir.Benchmarks
```
