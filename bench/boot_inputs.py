#!/usr/bin/env python3
"""Fetch only pinned first-party binaries and official vendor VM images for boot QA."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile

REPO = "nabedra/monitor"
INPUTS = {
    "monitor": dict(run=47115790629, artifact=15726001931, name="monitor-amd64",
        revision="abd74211909ea1278f904c6ba2c18ea0c6b2db74", workflow=".github/workflows/release.yml",
        archive="4ad122cba7d4e68238b2462219a2b0f013682fb300cf60a3d628338cd22ede02",
        binary="nabedra-monitor", sha256="230b2bb81365b1346a235a8c1d4b23157d8d040ec2d10ed23dbbfcd872d57f04"),
    "database": dict(run=47113219013, artifact=15724641004, name="acceptance-binaries",
        revision="d5b458c7d31999681723aca4218f259e19bb5bcf", workflow=".github/workflows/acceptance.yml",
        archive="9c35ba989dc0a10bdd1c9c0e63e0cc15c613be124ca1f705269aa6d185f22fb9",
        binary="nabedra-db", sha256="5f4b97149da4229de472194a7c1d3257bf3a1f5eb287eeb00c24e329b996eba7"),
}
IMAGES = {
    "ubuntu": dict(url="https://cloud-images.ubuntu.com/noble/20261017/noble-server-cloudimg-amd64.img",
        sha256="04e8f2461a16a44e78a370284471f29616cdd9baf1893df25807b71f985b6c94"),
    "amazon": dict(url="https://cdn.amazonlinux.com/al2023/os-images/2023.12.20261127.0/kvm/al2023-kvm-2023.12.20261127.0-kernel-6.1-x86_64.xfs.gpt.qcow2",
        sha256="d99dd3477cdaf7aa6c0aa79ae27ff4487432985a45651d5dbbd0e32834feae31"),
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{REPO}/{path}"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--guest", choices=IMAGES, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    evidence = {"repository": REPO, "binaries": {}, "guest": IMAGES[args.guest]}
    try:
        for label, item in INPUTS.items():
            run = api(f"actions/runs/{item['run']}")
            artifact = api(f"actions/artifacts/{item['artifact']}")
            assert run["head_repository"]["full_name"] == REPO, run
            assert run["head_sha"] == item["revision"] and run["path"] == item["workflow"], run
            assert artifact["workflow_run"]["id"] == item["run"], artifact
            assert artifact["name"] == item["name"] and not artifact["expired"], artifact
            assert artifact["digest"] == "sha256:" + item["archive"], artifact
            archive = args.out / f"{label}.zip"
            with archive.open("wb") as stream:
                subprocess.run(["gh", "api", f"repos/{REPO}/actions/artifacts/{item['artifact']}/zip"],
                               stdout=stream, check=True, timeout=300)
            assert digest(archive) == item["archive"], "artifact archive checksum mismatch"
            with zipfile.ZipFile(archive) as source:
                matches = [n for n in source.namelist() if Path(n).name == item["binary"]]
                assert len(matches) == 1, matches
                binary = args.out / item["binary"]
                binary.write_bytes(source.read(matches[0]))
            assert digest(binary) == item["sha256"], "binary checksum mismatch"
            binary.chmod(0o755)
            evidence["binaries"][label] = {**item, "source_run_conclusion": run["conclusion"]}
        image = args.out / "base.qcow2"
        subprocess.run(["curl", "--fail", "--location", "--retry", "2", "--max-time", "600",
                        IMAGES[args.guest]["url"], "--output", str(image)], check=True)
        assert digest(image) == IMAGES[args.guest]["sha256"], "official guest image checksum mismatch"
        evidence["result"] = "verified"
    except Exception as error:
        evidence.update(result="failed-input-verification", error=str(error))
        raise
    finally:
        (args.out / "inputs.json").write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
