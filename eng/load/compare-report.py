#!/usr/bin/env python3
"""eng/load/compare.sh çıktısından karşılaştırma tablosu (Markdown).

Her LoadGen basamağı için: verilen ve tamamlanan hız, uçtan uca workflow p50/p99, activity schedule-to-start p50,
başlatma p99; basamağın ölçüm penceresindeki (ısınmadan sonra) sunucu ve PostgreSQL işlemcisi (ortalama ve tepe,
çekirdek cinsinden: docker stats'ın %100'ü bir çekirdek) ve sunucunun en yüksek belleği.
"""
import json, os, re, sys
from datetime import datetime

d = sys.argv[1]
# Sunucu adı (dosya öneki) -> izlenen konteyner. seyir-ra: runtime async ile derlenmiş Seyir.
CONTAINERS = {"seyir": "seyir-load-seyir-1", "seyir-ra": "seyir-load-seyir-1", "temporal": "seyir-load-temporal-1",
              "seyir-sqlite": "seyir-load-seyir-sqlite-1"}
UNITS = {"B": 1 / 1048576, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}

def mem_mb(text):
    m = re.match(r"([\d.]+)\s*([A-Za-z]+)", text.split("/")[0].strip())
    return float(m.group(1)) * UNITS.get(m.group(2), 1) if m else 0.0

def stats(path):
    rows = []
    if not os.path.exists(path):
        return rows
    for line in open(path):
        parts = line.strip().split(",")
        if len(parts) < 4:
            continue
        t, name, cpu, mem = parts[0], parts[1], parts[2], parts[3]
        try:
            rows.append((int(t), name, float(cpu.rstrip("%")) / 100, mem_mb(mem)))
        except ValueError:
            pass
    return rows

def ts(text):
    # .NET kesirli saniyeyi 7 haneye kadar yazar, sondaki sıfırları atar; eski Python'lar yalnızca 3 ya da 6 hane okur.
    m = re.match(r"(.*T\d\d:\d\d:\d\d)(?:\.(\d+))?(.*)", text)
    frac = (m.group(2) or "0")[:6].ljust(6, "0")
    return datetime.fromisoformat(f"{m.group(1)}.{frac}{m.group(3)}").timestamp()

def window(rows, start, end, server):
    s = [r for r in rows if start <= r[0] <= end and r[1] == server]
    p = [r for r in rows if start <= r[0] <= end and "postgres" in r[1]]
    avg = lambda xs: sum(xs) / len(xs) if xs else None
    return (avg([r[2] for r in s]), max([r[2] for r in s], default=None), max([r[3] for r in s], default=None),
            avg([r[2] for r in p]), max([r[3] for r in p], default=None))

def fmt(v, unit="", digits=1):
    if v is None:
        return "—"
    return f"{v:,.{digits}f}{unit}".replace(",", " ")

def ms(v):
    if v is None:
        return "—"
    return f"{v / 1000:.1f} sn" if v >= 1000 else f"{v:.0f} ms"

print("| Sunucu | Senaryo | Verilen | Tamamlanan | Workflow p50 | Workflow p99 | Activity bekleme p50 | Başlatma p99 | Sunucu CPU ort./tepe (çekirdek) | Sunucu bellek tepe | PostgreSQL CPU ort. | Hata |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|")
for f in sorted(os.listdir(d)):
    if not f.endswith(".json"):
        continue
    server = next((k for k in sorted(CONTAINERS, key=len, reverse=True) if f.startswith(k + "-")), None)
    if server is None:
        continue
    name = f[len(server) + 1:-5]
    container = CONTAINERS[server]
    rows = stats(os.path.join(d, f[:-5] + ".stats"))
    steps = json.load(open(os.path.join(d, f)))
    steps = steps if isinstance(steps, list) else [steps]
    for s in steps:
        start = ts(s["StartedAt"]) + s["WarmupSeconds"]
        end = ts(s["StartedAt"]) + s["DurationSeconds"]
        cpu_avg, cpu_max, mem_max, pg_avg, _ = window(rows, start, end, container)
        L = s["Latency"]
        get = lambda op, q: L.get(op, {}).get(q)
        errors = s["Failed"] + s["Incomplete"] + s["Skipped"]
        print(f"| {server} | {name} | {s['OfferedRate']:g}/sn | {s['CompletedPerSecond']:.0f}/sn | {ms(get('workflow', 'P50'))} | {ms(get('workflow', 'P99'))} | "
              f"{ms(get('activity_schedule_to_start', 'P50'))} | {ms(get('start', 'P99'))} | {fmt(cpu_avg, '', 2)} / {fmt(cpu_max, '', 2)} | "
              f"{fmt(mem_max, ' MB', 0)} | {fmt(pg_avg, '', 2)} | {errors if errors else ''} |")
