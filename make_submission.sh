#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Build the compressed folder for the submission form.
#
#   bash make_submission.sh
#
# Run `python report/make_report.py` first if you have just edited the team
# names, so the PDF inside the archive is current.
#
# The archive carries the report, the executed notebooks, every script, the
# results, the logs, and the HDFS/Colab material -- but not the raw NOAA data,
# which src/phase1_acquisition/download_noaa.py reproduces in about a minute.
# ---------------------------------------------------------------------------
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAME="BDA_Final_Project_Egypt_Climate"
OUT="$(dirname "${ROOT}")/${NAME}.zip"

cd "${ROOT}"
if [ ! -f report/BDA_Final_Report.pdf ]; then
  echo "report/BDA_Final_Report.pdf is missing -- run: python report/make_report.py" >&2
  exit 1
fi

rm -f "${OUT}"
git archive --format=zip --prefix="${NAME}/" -o "${OUT}" HEAD 2>/dev/null || {
  echo "not a clean git checkout; falling back to a direct zip" >&2
  python - "$OUT" "$NAME" <<'PY'
import sys, zipfile
from pathlib import Path
out, name = sys.argv[1], sys.argv[2]
skip = {".git", "__pycache__", ".ipynb_checkpoints", "data", "spark-warehouse",
        "metastore_db"}
root = Path.cwd()
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
    for p in sorted(root.rglob("*")):
        if p.is_dir() or any(part in skip for part in p.relative_to(root).parts):
            continue
        z.write(p, f"{name}/{p.relative_to(root).as_posix()}")
    z.write(root / "data" / "stations_egypt.csv", f"{name}/data/stations_egypt.csv")
PY
}

echo
echo "built: ${OUT}"
python - "$OUT" <<'PY'
import sys, zipfile
z = zipfile.ZipFile(sys.argv[1])
names = z.namelist()
total = sum(i.file_size for i in z.infolist())
print(f"       {len(names)} files, {total/1_048_576:.1f} MiB uncompressed")
for key in ("report/", "notebooks/", "src/", "results/logs/"):
    print(f"       {sum(1 for n in names if key in n):>3} under {key}")
PY
