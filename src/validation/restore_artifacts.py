import argparse
import hashlib
import json
import subprocess

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

parser = argparse.ArgumentParser()
parser.add_argument("--root", type=Path, default=ROOT)
args = parser.parse_args()

root = args.root.resolve()

layers = [
    "eda",
    "spatial",
    "scalable",
    "factorial",
    "business",
    "lakehouse",
    "warehouse",
    "olap"
]

allowed = {
    ".json",
    ".csv",
    ".ipynb",
    ".html",
    ".png",
    ".parquet"
}

restored = []

for layer in layers:

    prefix = f"docs/evidence/{layer}/"

    tracked = subprocess.check_output(
        ["git", "ls-files", "-z", prefix],
        cwd=root
    ).decode("utf-8").split("\0")

    count = 0

    for filename in tracked:

        if not filename:
            continue

        relative = Path(filename).relative_to(prefix)

        if relative.suffix.lower() not in allowed:
            continue

        if relative.name == "manifest.json":
            continue

        if "transactions" in relative.parts:
            continue

        content = subprocess.check_output(
            ["git", "show", f"HEAD:{filename}"],
            cwd=root
        )

        target = root / "artifacts" / layer / relative

        target.parent.mkdir(parents=True, exist_ok=True)

        if target.exists():

            if target.read_bytes() != content:
                raise RuntimeError(
                    f"Existing artifact differs: {target}"
                )

        else:
            target.write_bytes(content)

        restored.append({
            "source": filename,
            "destination": target.relative_to(root).as_posix(),
            "bytes": len(content),
            "sha256": hashlib.sha256(content).hexdigest()
        })

        count += 1

    assert count > 0, layer

    print(f"[OK] {layer}: {count} files restored or verified")

report = {
    "status": "passed",
    "source": "Git versioned historical evidence",
    "source_revision": subprocess.check_output(
        ["git", "rev-parse", "HEAD"],
        cwd=root,
        text=True
    ).strip(),
    "layers": len(layers),
    "files_restored_or_verified": len(restored),
    "raw_data_copied": False,
    "delta_tables_rebuilt": False,
    "models_retrained": False,
    "files": restored
}

output = root / "artifacts/restore_report.json"

output.write_bytes(
    (json.dumps(report, indent=2) + "\n").encode("utf-8")
)

print("[OK] Total files:", len(restored))
print("[OK] Historical artifacts restored")
