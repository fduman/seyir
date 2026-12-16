#!/usr/bin/env python3
"""docs/wiki bakım denetimi.

Kullanım (repo kökünden):
  python3 eng/check-wiki.py            # link + bayatlık denetimi
  python3 eng/check-wiki.py links      # yalnızca kod linkleri
  python3 eng/check-wiki.py stale      # yalnızca bayat olabilecek sayfalar
  python3 eng/check-wiki.py pages <dosya>...   # verilen kod dosyaları hangi wiki sayfalarını ilgilendiriyor

links: `[..](../../yol#Lnn)` linklerinin hedef dosyası var mı, satır dosya içinde mi, link metnindeki
       `Sembol` satırın ±8 satırı içinde geçiyor mu (kaymış satır numarası) denetlenir.
stale: her wiki sayfası için, sayfanın son değiştiği commit'ten SONRA o sayfanın kapsadığı kod yollarına
       dokunan commit'ler listelenir. Kod değişikliği ve wiki güncellemesi aynı commit'teyse uyarı çıkmaz.
Çıkış kodu: link hatası varsa 1 (bayatlık yalnızca uyarıdır).
"""
import os, re, subprocess, sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
WIKI = os.path.join(ROOT, "docs", "wiki")

# Kod yolu öneki -> wiki sayfaları. En uzun eşleşen önek(ler) kazanır; yeni dosya/klasör eklenince burayı güncelle.
MAP = [
    ("src/Seyir.Core/Nexus/", ["19"]),
    ("src/Seyir.Core/Ports/NexusEndpointStore.cs", ["10", "19"]),
    ("src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.Nexus.cs", ["11", "19"]),
    ("protos/seyir/persistence/v1/nexus.proto", ["10", "19"]),
    ("src/Seyir.Core/Flows/FlowEngine.Reset.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowEngine", ["05"]),
    ("src/Seyir.Core/Flows/FlowMachine.Schedule.cs", ["09"]),
    ("src/Seyir.Core/Flows/FlowMachine.Batch.cs", ["16"]),
    ("src/Seyir.Core/Flows/FlowMachine.Updates.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.Speculative.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.Sticky.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.Reset.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.Rebuild.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.Standalone.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.StepOperations.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowUpdates.cs", ["06"]),
    ("src/Seyir.Core/Flows/FlowRelay.cs", ["06"]),
    ("src/Seyir.Core/Flows/WorkflowCron.cs", ["06"]),
    ("src/Seyir.Core/Flows/CatalogEntries.cs", ["08"]),
    ("src/Seyir.Core/Flows/", ["05"]),
    ("src/Seyir.Core/Schedules/", ["09"]),
    ("src/Seyir.Core/Cells/", ["04"]),
    ("src/Seyir.Core/Queues/", ["04"]),
    ("src/Seyir.Core/Identity.cs", ["04", "01"]),
    ("src/Seyir.Core/NodeCounters.cs", ["04", "05"]),
    ("src/Seyir.Core/Lanes/", ["07"]),
    ("src/Seyir.Core/Workers/", ["07"]),
    ("src/Seyir.Core/Visibility/", ["08"]),
    ("src/Seyir.Core/Realms/", ["08"]),
    ("src/Seyir.Core/Rules/", ["18"]),
    ("src/Seyir.Core/Ports/", ["10"]),
    ("src/Seyir.Core/SeyirTracing.cs", ["12"]),
    ("src/Seyir.Persistence.Mongo/", ["17"]),
    ("src/Seyir.Persistence", ["10"]),
    ("src/Seyir.Cluster/", ["03"]),
    ("src/Seyir.Features/Node/NamespacePurger.cs", ["03", "08"]),
    ("src/Seyir.Features/Node/BatchOptions.cs", ["03", "16"]),
    ("src/Seyir.Features/Node/IBatchWakes.cs", ["03", "16"]),
    ("src/Seyir.Features/Batch/", ["16"]),
    ("src/Seyir.Features/Node/", ["03"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs", ["09", "11"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs", ["11", "16"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs", ["07", "11"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs", ["07", "11"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs", ["08", "11"]),
    ("src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs", ["08", "11"]),
    ("src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.Rules.cs", ["11", "18"]),
    ("src/Seyir.Features/WorkflowApi/PeerClients.cs", ["03", "11"]),
    ("src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs", ["03", "11"]),
    ("src/Seyir.Features/WorkflowApi/", ["11"]),
    ("src/Seyir.Features/Diagnostics/", ["07", "11"]),
    ("src/Seyir.Server/", ["12"]),
    ("src/Seyir.Observability/", ["12"]),
    ("src/Seyir.Ui/", ["12"]),
    ("src/Seyir.Protocol/", ["02"]),
    ("protos/seyir/persistence/", ["10"]),
    ("protos/seyir/", ["11"]),
    ("protos/", ["02"]),
    ("tests/Seyir.Architecture.Tests/", ["02", "13"]),
    ("tests/Seyir.Persistence.Conformance/Mongo", ["13", "17"]),
    ("tests/Seyir.Persistence.Conformance/", ["10", "13"]),
    ("tests/", ["13"]),
    ("bench/", ["13"]),
    ("eng/", ["13"]),
    (".github/", ["13"]),
    ("Directory.", ["02"]),
    ("Seyir.slnx", ["02"]),
    ("global.json", ["02", "13"]),
]


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def pages():
    return {f[:2]: f for f in sorted(os.listdir(WIKI)) if re.match(r"\d\d-.*\.md$", f)}


def pages_for(path):
    path = path.replace(os.sep, "/")
    hits = [(len(p), ps) for p, ps in MAP if path.startswith(p)]
    if not hits:
        return []
    best = max(h[0] for h in hits)
    return sorted({x for n, ps in hits if n == best for x in ps})


LINK = re.compile(r"\[([^\]]*)\]\((\.\./\.\./[^)#\s]+)(?:#L(\d+))?\)")
SYM = re.compile(r"`([^`]+)`")


def check_links():
    errors, warnings = [], []
    for name in pages().values():
        text = open(os.path.join(WIKI, name), encoding="utf-8").read()
        for m in LINK.finditer(text):
            label, rel, line = m.group(1), m.group(2), m.group(3)
            target = os.path.normpath(os.path.join(WIKI, rel))
            where = f"{name}: {m.group(0)}"
            if not os.path.exists(target):
                errors.append(f"{where} -> dosya yok")
                continue
            if not line or not os.path.isfile(target):
                continue
            lines = open(target, encoding="utf-8", errors="ignore").read().splitlines()
            n = int(line)
            if n > len(lines):
                errors.append(f"{where} -> satır {n} > {len(lines)}")
                continue
            for sym in SYM.findall(label):
                ident = re.split(r"[.(<\s]", sym.split("(")[0])[-1] if "." in sym.split("(")[0] else re.split(r"[(<\s]", sym)[0]
                if not re.fullmatch(r"[A-Za-z_]\w*", ident or ""):
                    continue
                window = "\n".join(lines[max(0, n - 9):n + 8])
                if not re.search(rf"\b{re.escape(ident)}\b", window):
                    warnings.append(f"{where} -> `{ident}` satır {n} civarında yok (satır kaymış olabilir)")
    return errors, warnings


def check_stale():
    out = []
    for key, name in pages().items():
        rel = f"docs/wiki/{name}"
        last = git("log", "-1", "--format=%H", "--", rel).strip()
        if not last:
            continue
        paths = sorted({p for p, ps in MAP if key in ps})
        if not paths:
            continue
        # Pathspec önek olarak eşleşir; dosya adı öneki (ör. "src/Seyir.Persistence") için glob kullan.
        specs = [f":(glob){p}**" if not p.endswith("/") else p for p in paths]
        log = git("log", "--format=%h %s", f"{last}..HEAD", "--", *specs).strip()
        if log:
            commits = [l for l in log.splitlines() if pages_touched(l.split()[0], key) is False]
            if commits:
                out.append((name, commits))
    return out


def pages_touched(commit, key):
    files = git("show", "--name-only", "--format=", commit).split()
    return any(f.startswith(f"docs/wiki/{key}-") for f in files)


def main(argv):
    mode = argv[1] if len(argv) > 1 else "all"
    if mode == "pages":
        p = pages()
        for f in argv[2:]:
            ps = pages_for(os.path.relpath(os.path.abspath(f), ROOT))
            print(f"{f}: {', '.join(p.get(x, x) for x in ps) or '(eşleme yok: eng/check-wiki.py MAP güncellenmeli)'}")
        return 0
    rc = 0
    if mode in ("all", "links"):
        errors, warnings = check_links()
        for e in errors:
            print("HATA   ", e)
        for w in warnings:
            print("UYARI  ", w)
        print(f"links: {len(errors)} hata, {len(warnings)} uyarı")
        rc = 1 if errors else 0
    if mode in ("all", "stale"):
        stale = check_stale()
        for name, commits in stale:
            print(f"BAYAT? {name}: sayfa güncellendikten sonra kapsadığı kodu değiştiren {len(commits)} commit")
            for c in commits[:10]:
                print("         ", c)
        print(f"stale: {len(stale)} sayfa gözden geçirilmeli")
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv))
