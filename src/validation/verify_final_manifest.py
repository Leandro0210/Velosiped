import argparse
import hashlib
import json
import subprocess

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = "docs/evidence/final/manifest.json"

parser = argparse.ArgumentParser()
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--create", action="store_true")
mode.add_argument("--staged", action="store_true")
args = parser.parse_args()


def read(relative):
    if args.staged:
        return subprocess.check_output(
            ["git", "show", f":{relative}"],
            cwd=ROOT
        )

    return (ROOT / relative).read_bytes()


def check_log(filename, expected):
    data = read(
        f"docs/evidence/final/{filename}"
    ).decode("utf-8")

    assert expected in data, filename

    print("[OK]", filename)


check_log(
    "historical_validation.txt",
    "101 passed, 8 deselected"
)

check_log(
    "full_environment_tests.txt",
    "109 passed"
)

check_log(
    "clean_dashboard_tests.txt",
    "Ran 18 tests"
)

assert read(
    "docs/evidence/final/clean_dashboard_tests.txt"
).decode("utf-8").rstrip().endswith("OK")

check_log(
    "clean_lineage_tests.txt",
    "All 36 serving KPI values reconciled"
)

check_log(
    "artifact_restore_results.txt",
    "Total files: 208"
)

check_log(
    "clean_release_validation.txt",
    '"manifest_and_document_checks": 84'
)


if args.create:

    files = []

    for folder in [
        "docs/final",
        "docs/evidence/final",
        "src/validation"
    ]:
        for path in (ROOT / folder).rglob("*"):

            if not path.is_file():
                continue

            if path.suffix.lower() not in {
                ".md", ".txt", ".json", ".csv",
                ".png", ".jpg", ".jpeg", ".webp",
                ".py", ".sh"
            }:
                continue

            relative = path.relative_to(ROOT).as_posix()

            if relative == MANIFEST:
                continue

            content = path.read_bytes()

            files.append({
                "path": relative,
                "bytes": len(content),
                "sha256": hashlib.sha256(
                    content
                ).hexdigest()
            })

    files.sort(key=lambda item: item["path"])

    (ROOT / MANIFEST).write_bytes(
        (
            json.dumps(files, indent=2)
            + "\n"
        ).encode("utf-8")
    )

    print("[OK] Final manifest generated")


manifest = json.loads(read(MANIFEST))

assert manifest

assert len(manifest) == len({
    item["path"] for item in manifest
})

screenshots = 0

for item in manifest:

    content = read(item["path"])

    assert len(content) == item["bytes"], item["path"]

    assert hashlib.sha256(
        content
    ).hexdigest() == item["sha256"], item["path"]

    if item["path"].startswith(
        "docs/evidence/final/screenshots/"
    ):
        screenshots += 1

    print("[OK]", item["path"])

assert screenshots == 5

print("[OK] Screenshots verified:", screenshots)
print("[OK] Final evidence files verified:", len(manifest))
print("[OK] Final manifest validation completed")
