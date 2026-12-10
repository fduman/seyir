#!/usr/bin/env python3
"""Rolling deploy ölçümünün (chaos5.sh) analizi: hatalar, gecikme zaman çizelgesi ve cell devir süreleri.

Kullanım: analyze-rolling.py <dizin>
"""
import csv, glob, os, re, sys
from datetime import datetime, timezone

d = sys.argv[1]

def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]

events = [(int(r['unix_ms']), r['event']) for r in csv.DictReader(open(os.path.join(d, 'events.csv')))]
t0 = next(t for t, e in events if e == 'load-start')
rel = lambda ms: (ms - t0) / 1000.0
faults = [(t, e) for t, e in events if e.split()[0] in ('stop-begin', 'kill')]

print('=== olaylar (yük başlangıcından sn)')
for t, e in events:
    print(f'{rel(t):8.1f}  {e}')

# Ham örnekler
samples = []  # (start_ms, scenario, op, ms)
errors = []   # (ms, scenario, type)
for f in sorted(glob.glob(os.path.join(d, 'raw-*.csv'))):
    s = os.path.basename(f)[4:-4]
    for r in csv.DictReader(open(f)):
        st, op, ms = float(r['start_unix_ms']), r['op'], float(r['ms'])
        if op.startswith('error.'):
            errors.append((st, s, op[6:]))
        else:
            samples.append((st, s, op, ms))

print('\n=== istemci hataları (SDK varsayılan yeniden denemesinden sonra kalanlar)')
print(f'toplam {len(errors)}')
by = {}
for t, s, k in errors:
    by.setdefault((s, k), []).append(rel(t))
for (s, k), ts in sorted(by.items()):
    print(f'  {s:9s} {k:28s} {len(ts):5d}  ilk {min(ts):6.1f} sn, son {max(ts):6.1f} sn')
print('hata zamanlarının 5 sn kovaları (kova başı sn: adet)')
bins = {}
for t, s, k in errors:
    b = int(rel(t) // 5 * 5)
    bins[b] = bins.get(b, 0) + 1
print('  ' + ', '.join(f'{b}:{n}' for b, n in sorted(bins.items())) if bins else '  yok')

# Gecikme: başlatma ve signal, 5 sn kovalar
print('\n=== gecikme zaman çizelgesi (istek başlangıcına göre 5 sn kovalar; ms)')
first_fault = faults[0][0] if faults else None
for op in ('start', 'signal'):
    xs = [(st, ms) for st, s, o, ms in samples if o == op]
    if not xs:
        continue
    base = [ms for st, ms in xs if first_fault is None or st < first_fault]
    print(f'{op}: hatasız taban (ilk hatadan önce) n={len(base)} p50={pct(base,50):.0f} p99={pct(base,99):.0f} max={max(base or [0]):.0f}')
    kb = {}
    for st, ms in xs:
        kb.setdefault(int(rel(st) // 5 * 5), []).append(ms)
    thr = max(500.0, 3 * pct(base, 99))
    print(f'  p99 > {thr:.0f} ms olan kovalar (kova: n p50 p99 max):')
    hot = [(b, v) for b, v in sorted(kb.items()) if pct(v, 99) > thr]
    for b, v in hot:
        print(f'    {b:4d}: {len(v):4d} {pct(v,50):7.0f} {pct(v,99):7.0f} {max(v):7.0f}')
    if not hot:
        print('    yok')
    worst = max(kb.items(), key=lambda kv: pct(kv[1], 99))
    print(f'  en kötü kova {worst[0]} sn: p99 {pct(worst[1],99):.0f} ms, max {max(worst[1]):.0f} ms')

# Workflow toplam süresi: arıza pencerelerinde
print('\n=== workflow süresi (senaryo başına, başlangıcı arıza öncesi / sonrası 60 sn içinde olanlar; ms)')
for s in sorted({x[1] for x in samples}):
    xs = [(st, ms) for st, sc, o, ms in samples if o == 'workflow' and sc == s]
    if not xs:
        continue
    base = [ms for st, ms in xs if first_fault is None or st < first_fault]
    near = [ms for st, ms in xs if any(0 <= st - t < 60000 for t, e in faults)]
    print(f'  {s:9s} taban p50 {pct(base,50):7.0f} p99 {pct(base,99):7.0f} | arıza +60 sn p50 {pct(near,50):7.0f} p99 {pct(near,99):7.0f} max {max(near or [0]):7.0f}')

# Düğüm logları
ts_re = re.compile(r'^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z\s+(.*)$')
acq_re = re.compile(r'Cell (\d+) acquired with epoch (\d+)')
lost_re = re.compile(r'Cell (\d+) (?:ownership lost|lease \(epoch \d+\) was taken over)')
rel_re = re.compile(r'Cell (\d+) released')
mem_re = re.compile(r'Node (\S+) sees (\d+) live members')
logs = []  # (ms, node, kind, cell)
for f in sorted(glob.glob(os.path.join(d, 'node-*.log'))):
    node = os.path.basename(f)[5:-4]
    for line in open(f, errors='replace'):
        m = ts_re.match(line)
        if not m:
            continue
        frac = (m.group(2) or '.0')[:7]
        t = datetime.strptime(m.group(1) + frac, '%Y-%m-%dT%H:%M:%S.%f').replace(tzinfo=timezone.utc).timestamp() * 1000
        msg = m.group(3)
        if (a := acq_re.search(msg)):
            logs.append((t, node, 'acq', int(a.group(1))))
        elif (r := rel_re.search(msg)):
            logs.append((t, node, 'rel', int(r.group(1))))
        elif (l := lost_re.search(msg)):
            logs.append((t, node, 'lost', int(l.group(1))))
        elif (mm := mem_re.search(msg)):
            logs.append((t, node, 'mem', int(mm.group(2))))

print('\n=== cell devirleri (arıza başına; sn, arıza başlangıcından)')
for i, (t, e) in enumerate(events):
    kind = e.split()[0]
    if kind not in ('stop-begin', 'kill', 'start-begin'):
        continue
    target = e.split()[1]
    nxt = next((tt for tt, ee in events[i + 1:] if ee.split()[0] in ('stop-begin', 'kill', 'start-begin', 'faults-done')), t + 90000)
    window = [x for x in logs if t <= x[0] < min(nxt, t + 90000)]
    acq = [x for x in window if x[2] == 'acq']
    lost = [x for x in window if x[2] == 'lost']
    mem = [x for x in window if x[2] == 'mem']
    print(f'{rel(t):7.1f} {e}')
    if acq:
        ds = [(x[0] - t) / 1000 for x in acq]
        nodes = sorted({x[1] for x in acq})
        print(f'    devralınan cell {len(acq)} ({", ".join(nodes)}): ilk {min(ds):.2f} sn, son {max(ds):.2f} sn')
    else:
        print('    devralınan cell yok')
    if lost:
        print(f'    kayıp/fence logu {len(lost)}: ' + ', '.join(sorted({f"{x[1]}:{x[3]}" for x in lost}))[:300])
    if mem:
        print('    üyelik değişimi: ' + ', '.join(f'{x[1]}@{(x[0]-t)/1000:.1f}sn={x[3]}' for x in mem[:8]))
    if kind in ('stop-begin',):
        end = next((tt for tt, ee in events[i:] if ee == f'stop-end {target}'), None)
        if end:
            print(f'    düzgün kapanış süresi {(end - t)/1000:.2f} sn')

# Cell başına zaman çizelgesi: bir arızada (durdurma ya da kill) durdurulan düğümün cell'leri ne kadar sahipsiz kaldı,
# bir cell kaç kez el değiştirdi.
print('\n=== cell başına sahipsiz kalma (arıza başına)')
logs.sort()
target_of = lambda e: e.split()[1]
fault_idx = [i for i, (t, e) in enumerate(events) if e.split()[0] in ('stop-begin', 'kill')]
for i in fault_idx:
    t, e = events[i]
    node = target_of(e)
    nxt = next((tt for tt, ee in events[i + 1:] if ee.split()[0] in ('stop-begin', 'kill')), None) or events[-1][0]
    # Arızadan önce bu düğümün en son devraldığı cell'ler (bırakılmamış olanlar)
    owned = {}
    for x in logs:
        if x[0] >= t:
            break
        if x[2] == 'acq':
            owned[x[3]] = x[1]
        elif x[2] in ('rel', 'lost') and owned.get(x[3]) == x[1]:
            owned.pop(x[3])
    cells = sorted(c for c, n in owned.items() if n == node)
    gaps, moves = [], {}
    for c in cells:
        rel_t = next((x[0] for x in logs if x[3] == c and x[2] == 'rel' and x[1] == node and t <= x[0] < nxt), None)
        start = rel_t if (rel_t is not None and e.startswith('stop')) else t
        acq = next((x for x in logs if x[3] == c and x[2] == 'acq' and x[0] >= start and x[1] != node), None)
        if acq is None:  # başka düğüm devralmadı (geri dönen düğüm aldı)
            acq = next((x for x in logs if x[3] == c and x[2] == 'acq' and x[0] >= start), None)
        if acq is not None and acq[0] < nxt:
            gaps.append((acq[0] - start) / 1000)
        moves[c] = sum(1 for x in logs if x[3] == c and x[2] == 'acq' and t <= x[0] < nxt)
    kind = 'bırakma→devralma' if e.startswith('stop') else 'kill→devralma'
    if gaps:
        print(f'{rel(t):7.1f} {e}: {len(cells)} cell, {kind} p50 {pct(gaps,50):.2f} sn, en kötü {max(gaps):.2f} sn; '
              f'cell başına el değiştirme en çok {max(moves.values())} (toplam {sum(moves.values())})')
    else:
        print(f'{rel(t):7.1f} {e}: {len(cells)} cell, devralma görülmedi')

# İstemcilerin gördüğü "connection refused" (iletilen istek ulaşamadı) sayısı
refused = 0
for f in glob.glob(os.path.join(d, '*.log')):
    if os.path.basename(f).startswith(('node-', 'verify-')):
        continue
    refused += sum(1 for line in open(f, errors='replace') if 'Connection refused' in line)
print(f'\nistemci loglarında "Connection refused" satırı: {refused}')

# Yanlış "öldü" kararları (pgpause modu ve genel): yük başladıktan sonraki üyelik değişimleri, cell kayıpları ve
# heartbeat hataları. Arızasız koşuda (pgpause) üyelik değişimi ve kayıp 0 olmalı.
load_start = next((t for t, e in events if e == 'load-start'), None)
if load_start is not None:
    after = [x for x in logs if x[0] >= load_start]
    mem_changes = sum(1 for x in after if x[2] == 'mem')
    losses = sum(1 for x in after if x[2] == 'lost')
    hb_fail = 0
    for f in glob.glob(os.path.join(d, 'node-*.log')):
        hb_fail += sum(1 for line in open(f, errors='replace') if 'LoggingNodeEvents[1202]' in line)
    pauses = sum(1 for _, e in events if e.startswith('pause '))
    print(f'yük sırasında: üyelik değişimi logu {mem_changes}, cell kaybı/fence {losses}, heartbeat hatası {hb_fail}'
          + (f' (postgres duraklatması {pauses})' if pauses else ''))
