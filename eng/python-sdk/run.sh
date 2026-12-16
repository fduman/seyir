#!/bin/bash
# Python SDK'nın (temporalio/sdk-python) kendi testlerini çalışan bir Seyir sunucusuna karşı koşturur.
#
# Kullanım: eng/python-sdk/run.sh [pytest argümanları...]
#   Argüman verilmezse eng/python-sdk/tests.txt koşulur, eng/python-sdk/deselect.txt dışarıda kalır;
#   eng/python-sdk/serial.txt'tekiler paralel geçişten sonra tek işçide, tests/nexus ayrı bir geçişte koşulur.
# Ortam:
#   PYSDK_VERSION  SDK sürümü; PyPI tekerleği ve aynı git etiketinin tests/ klasörü (varsayılan: 1.37.0)
#   PYSDK_DIR      çalışma klasörü (varsayılan: ~/repos/temporal-sdk-python-run)
#   SEYIR_ADDR     Seyir'in adresi (varsayılan: localhost:7233)
#   PYTEST_WORKERS paralel pytest işçisi (varsayılan: 4)
# Önkoşul: uv, git ve 7233'te çalışan Seyir, ör.
#   dotnet run --project src/Seyir.Server -- --Seyir:Sqlite:ConnectionString='Data Source=/tmp/seyir-pysdk.db'
# SDK kaynaktan derlenmez (Rust köprüsü): PyPI tekerleği kurulur, testler kaynak paket onu gölgelemesin diye ayrı klasörde
# koşulur. Gömülü dev sunucu isteyen testler (requires_local_server) dışarıda kalır. tests/nexus'ta bu süzgeç kapatılır:
# işaret yalnızca dev sunucunun dynamic config'i içindir ve uçtan uca testlerin hepsinde vardır; süzgeç açıkken geçen
# testler sunucuya hiç gitmez.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
version=${PYSDK_VERSION:-1.37.0}
dir=${PYSDK_DIR:-$HOME/repos/temporal-sdk-python-run}
addr=${SEYIR_ADDR:-localhost:7233}
mkdir -p "$dir"
if [ ! -d "$dir/src-$version" ]; then
  git clone -q --depth 1 --branch "$version" https://github.com/temporalio/sdk-python "$dir/src-$version"
fi
cd "$dir"
rm -rf tests && cp -R "src-$version/tests" tests
if [ ! -f ".venv-$version/ok" ]; then
  uv venv -q -p 3.11 ".venv-$version"
  uv pip install -q -p ".venv-$version/bin/python" "temporalio[grpc,opentelemetry,pydantic]==$version" \
    "pytest>=9.0,<9.2" "pytest-asyncio>=0.21,<0.22" "pytest-timeout~=2.2" "pytest-xdist>=3.6,<4" "pytest-rerunfailures>=16.1" \
    "psutil>=5.9.3,<6" "httpx>=0.28.1" "googleapis-common-protos>=1.75.0,<2" "cryptography>=46" "toml" "moto[s3,server]>=5" \
    "opentelemetry-exporter-otlp-proto-grpc>=1.11.1,<2" "opentelemetry-semantic-conventions>=0.40b0,<1"
  touch ".venv-$version/ok"
fi
# pytest ayarları kaynak pyproject'ten; dev sunucu isteyen testler dışarıda.
python3 - "src-$version/pyproject.toml" <<'PY'
import re, sys
src = open(sys.argv[1]).read()
block = re.search(r'\[tool\.pytest\.ini_options\].*?(?=\n\[)', src, re.S).group(0)
block = block.replace('[tool.pytest.ini_options]', '[tool.pytest.ini_options]\naddopts = "-m \'not requires_local_server\'"', 1)
open('pyproject.toml', 'w').write(block + '\n')
PY
args=("$@")
pytest=(".venv-$version/bin/python" -m pytest -E "$addr" -p no:cacheprovider -q -rfE --timeout 120)
if [ ${#args[@]} -gt 0 ]; then
  exec "${pytest[@]}" "${args[@]}"
fi
# Varsayılan koşu: paralel geçiş, ardından serial.txt'tekiler tek işçide (paralelde birbirini etkileyenler).
serial=()
while read -r t; do serial+=("$t"); done < <(grep -v '^#' "$here/serial.txt" | sed 's/ *#.*//' | grep -v '^$')
while read -r t; do args+=("$t"); done < <(grep -v '^#' "$here/tests.txt" | grep -v '^$')
deselect=()
while read -r t; do deselect+=("--deselect" "$t"); done < <(grep -v '^#' "$here/deselect.txt" | sed 's/ *#.*//' | grep -v '^$')
args+=("${deselect[@]}")
if [ ${#serial[@]} -gt 0 ]; then  # bash 3.2 (macOS): boş dizi set -u altında açılamaz
  for t in "${serial[@]}"; do args+=("--deselect" "$t"); done
fi
status=0
"${pytest[@]}" "${args[@]}" -n "${PYTEST_WORKERS:-4}" || status=$?
if [ ${#serial[@]} -gt 0 ]; then
  "${pytest[@]}" "${serial[@]}" || status=$?
fi
"${pytest[@]}" -o addopts= tests/nexus "${deselect[@]}" -n "${PYTEST_WORKERS:-4}" || status=$?
exit $status
