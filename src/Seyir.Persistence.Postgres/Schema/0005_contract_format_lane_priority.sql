-- Küme biçim düzeyi 5: lane işlerinin öncelik seviyesi ve pass'i (RecordFormats.LanePriority). Şema değişikliği yok; bu
-- contract adımı yalnızca bütün düğümlerin lane_task'ı (subqueue, pass, task_no) sırasıyla okuduğunu işaretler. O zamana
-- kadar lane her işi varsayılan seviyeye (3) pass 0 ile yazar. Eski sürüm düğüm canlıyken uygulanmaz.
SELECT 1;
