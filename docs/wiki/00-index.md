# Seyir Code Wiki

Seyir'in kodunu anlamak ve değiştirebilmek için hazırlanmış teknik wiki. Kodun `2824eae` commit'indeki hâlini
anlatır. Davranış ve ayar referansı için kök [README.md](../../README.md) dosyası esastır; bu wiki ise **kodun içini**
anlatır: hangi sınıf ne yapar, istek nereden geçer, neyi değiştirince ne kırılır.

## Okuma sırası

**Önce temel (1–2 saat):**

1. [01 — Genel bakış, Temporal'a giriş ve sözlük](01-genel-bakis.md): Temporal'ı az biliyorsan buradan başla. Seyir
   terimleri (Flow, Cell, Lane, Turn, Step, Journal, Relay…) burada tanımlanır.
2. [02 — Proje yapısı, katmanlar ve build](02-proje-yapisi.md): hangi kod nerede, kim kime bağımlı.
3. [14 — Uçtan uca akışlar](14-uctan-uca-akislar.md): bir workflow'un başlatılmasından bitişine kadar kodun içinden
   geçen yol. Alan sayfalarına geçmeden önce resmin bütününü verir.

**Sonra çekirdek:**

4. [05 — Flow çekirdeği: FlowEngine ve FlowMachine](05-flow-cekirdek.md): sistemin kalbi. Durum makinesi, turn ve
   step yaşam döngüsü, komutlar, yazma yolu, eşzamanlılık.
5. [04 — Cell'ler ve kuyruklar](04-cell-kuyruklar.md): epoch fencing, transactional outbox, Dispatch/Alarm/Relay/Catalog
   işleyicileri.
6. [07 — Lane'ler (task queue) ve worker'lar](07-lanes-workers.md): poll, sync match, backlog, sticky.

**Ardından ihtiyaca göre:**

7. [03 — Düğüm ve küme](03-node-kume.md): üyelik, halka, cell devri, istek yönlendirme, düğüm düşmesi.
8. [06 — Flow özellikleri](06-flow-ozellikler.md): update ve spekülatif turn, sticky, reset/rebuild, standalone
   activity, step operasyonları, relay (dış signal, child), cron.
9. [08 — Görünürlük ve namespace'ler](08-gorunurluk-namespace.md): sorgu dili, search attribute, namespace yaşam
   döngüsü, retention.
10. [09 — Schedule'lar](09-schedule.md): takvim motoru, örtüşme politikaları, backfill.
    [16 — Batch işleri](16-batch.md): toplu işlemler (StartBatchOperation), batch flow türü, ilk kapılı kayıt türü.
    [18 — Workflow kuralları](18-workflow-kurallari.md): bir sorguya uyan çalışan workflow'ları durduran küme kuralları.
    [19 — Nexus](19-nexus.md): namespace'ler arası işlem çağrısı (yapım aşamasında; bugün endpoint kaydı, worker tarafı ve eşzamanlı işlemler).
11. [10 — Persistence](10-persistence.md): port sözleşmeleri, tam şema, SQLite ve Postgres farkları, migration'lar.
    [17 — MongoDB adaptörü](17-mongodb.md): transaction, fence şeritleri, belge modeli (yapım aşamasında).
12. [11 — gRPC API katmanı](11-api.md): her Temporal RPC'si → işleyici → çekirdek eşlemesi; Admin/Operator/Node servisleri.
13. [12 — Host, gözlemlenebilirlik ve arayüz](12-host-gozlem-ui.md): `SeyirHost`, yapılandırma, metrikler, trace'ler, Blazor UI.
14. [13 — Test, benchmark ve yük altyapısı](13-test-altyapi.md): test projeleri, nasıl çalıştırılır, yeni test nereye yazılır.

**Kod değiştirirken:**

15. [15 — Değişiklik rehberi](15-degisiklik-rehberi.md): değişmez kurallar, sık değişiklikler için tarifler, tespit
    edilen tutarsızlıklar ve olası hatalar.

## Haritalar

### Konuya göre

| Soru | Sayfa |
| --- | --- |
| Bir workflow başlatıldığında ne olur? | [14 §3](14-uctan-uca-akislar.md#3-workflow-başlatma), [05 §4.2](05-flow-cekirdek.md) |
| Worker işi nasıl alır? | [14 §4–5](14-uctan-uca-akislar.md#4-turnün-lanee-gitmesi-dispatch), [07](07-lanes-workers.md) |
| History nerede ve nasıl saklanır? | [05 §3.5](05-flow-cekirdek.md), [10](10-persistence.md) |
| İki düğüm aynı workflow'a yazarsa ne olur? | [04](04-cell-kuyruklar.md) (epoch), [05 §5](05-flow-cekirdek.md) (StateVersion) |
| Bir düğüm çökerse? | [14 §18](14-uctan-uca-akislar.md#18-düğüm-düşmesi-ve-cell-devri), [03](03-node-kume.md) |
| Timer'lar ve zaman aşımları nasıl çalışır? | [04](04-cell-kuyruklar.md) (alarm), [05 §4.6–4.7](05-flow-cekirdek.md) |
| Ne bellekte, ne kalıcı? | [05 §5.3](05-flow-cekirdek.md), [06](06-flow-ozellikler.md) (kalıcı/bellek tablosu) |
| Hangi RPC destekleniyor? | [11](11-api.md) |
| Hangi ayar ne işe yarar? | [12](12-host-gozlem-ui.md), [README](../../README.md) |
| Şema ve tablolar | [10](10-persistence.md) |
| Testleri nasıl çalıştırırım? | [13](13-test-altyapi.md) |

### Koda göre

| Proje / klasör | Sayfa |
| --- | --- |
| `src/Seyir.Core/Flows/FlowEngine*.cs`, `FlowMachine.cs`, `FlowCodec.cs`, `JournalReader.cs` | [05](05-flow-cekirdek.md) |
| `src/Seyir.Core/Flows/FlowMachine.{Updates,Speculative,Sticky,Reset,Rebuild,Standalone,StepOperations,DispatchRetry}.cs`, `FlowUpdates.cs`, `FlowRelay.cs`, `WorkflowCron.cs` | [06](06-flow-ozellikler.md) |
| `src/Seyir.Core/Flows/FlowMachine.Schedule.cs`, `src/Seyir.Core/Schedules/` | [09](09-schedule.md) |
| `src/Seyir.Core/Cells/`, `src/Seyir.Core/Queues/`, `Identity.cs` | [04](04-cell-kuyruklar.md) |
| `src/Seyir.Core/Lanes/`, `src/Seyir.Core/Workers/` | [07](07-lanes-workers.md) |
| `src/Seyir.Core/Visibility/`, `src/Seyir.Core/Realms/` | [08](08-gorunurluk-namespace.md) |
| `src/Seyir.Core/Ports/`, `src/Seyir.Persistence*/` | [10](10-persistence.md) |
| `src/Seyir.Cluster/`, `src/Seyir.Features/Node/` | [03](03-node-kume.md) |
| `src/Seyir.Features/WorkflowApi/` | [11](11-api.md) |
| `src/Seyir.Server/`, `src/Seyir.Observability/`, `src/Seyir.Ui/`, `SeyirTracing.cs` | [12](12-host-gozlem-ui.md) |
| `tests/`, `bench/`, `eng/`, `.github/` | [13](13-test-altyapi.md) |
| `protos/`, `Directory.Build.*`, `Seyir.slnx` | [02](02-proje-yapisi.md) |

## Bu wiki hakkında

- Kodun `2824eae` commit'indeki hâli okunarak yazıldı. Dosya:satır referansları o commit'e göredir ve kod değiştikçe
  kayar; metot adıyla aramak daha güvenlidir.
- Her alan sayfasının sonunda **Bilinen eksikler** bölümü vardır. Kaynakları README'deki "Bilinen eksikler" ve koddaki
  `NotSupported`/`FeatureDisabled`/`Unimplemented` noktalarıdır.
- "Doğrulanmadı" ya da "koddan çıkarım" diye işaretlenen iddialar kod okumasına dayanır; test ya da çalıştırma ile
  sınanmadı.
- Kod yorumlarında geçen numaralı "doğruluk kuralları" (kural 1, 2, 3…) repoda değil, "Seyir — Faz Planı"
  dokümanındadır. Wiki bunları yalnızca yorumlardaki bağlamıyla anar.

## Bakım: wiki kodla birlikte değişir

Davranışı, yapıyı ya da sözleşmeyi değiştiren her kod değişikliği, ilgili wiki sayfalarının **aynı commit'te**
güncellenmesini de kapsar.

```
python3 eng/check-wiki.py pages <değişen dosyalar>   # hangi sayfalar etkileniyor
python3 eng/check-wiki.py                            # kırık/kaymış kod linkleri + bayat olabilecek sayfalar
```

Kod yolu → sayfa eşlemesi `eng/check-wiki.py` içindeki `MAP` tablosundadır. Yeni klasör ya da dosya eklenince oraya da eklenir.
