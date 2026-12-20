"""Capture exact certificate-data license evidence without extracting the datasets."""

import hashlib
import io
import json
import pathlib
import subprocess
import sys
import tarfile
import tempfile
import tomllib

REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
LICENSE = "CDLA-Permissive-2.0"
VERSION = "1.0.12"
PACKAGES = (
    ("fixture", "webpki-root-certs", "293198dcebfb821155b5092ab94b5a82ff180eddd7241df3bd6e66a4ffd1a585"),
    ("product", "webpki-roots", "7265c9301c16a8711c992c2d8da90ee77ef54b1ed51482d6dfeb00dc756b1297"),
)
MAX_DOCUMENT_BYTES = 128 * 1024


def sha256(data):
    """Return the SHA-256 digest in canonical hexadecimal form."""
    return hashlib.sha256(data).hexdigest()


def require_locked(lock_bytes, name, checksum):
    """Reject changed or ambiguous package identities before archive retrieval."""
    entries = [p for p in tomllib.loads(lock_bytes.decode())["package"] if p["name"] == name]
    if len(entries) != 1 or any(entries[0].get(k) != v for k, v in {
        "version": VERSION, "source": REGISTRY, "checksum": checksum,
    }.items()):
        raise ValueError(f"{name}: reviewed locked identity changed")


def inspect_archive(archive_bytes, name, checksum):
    """Check a registry archive and return only its license and README bytes."""
    if sha256(archive_bytes) != checksum:
        raise ValueError(f"{name}: archive checksum mismatch")
    prefix = f"{name}-{VERSION}/"
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        def document(filename):
            matches = [m for m in archive.getmembers() if m.name == prefix + filename]
            if len(matches) != 1 or not matches[0].isfile():
                raise ValueError(f"{name}: missing or ambiguous {filename}")
            member = matches[0]
            if not 0 < member.size <= MAX_DOCUMENT_BYTES:
                raise ValueError(f"{name}: unexpected {filename} size")
            with archive.extractfile(member) as stream:
                data = stream.read()
            if len(data) != member.size:
                raise ValueError(f"{name}: truncated {filename}")
            return data

        manifest = tomllib.loads(document("Cargo.toml").decode())["package"]
        if (manifest.get("name"), manifest.get("version"), manifest.get("license")) != (
            name, VERSION, LICENSE,
        ):
            raise ValueError(f"{name}: package license or identity changed")
        license_text = document("LICENSE")
        readme = document("README.md")
        if b"Community Data License Agreement" not in license_text or b"CCADB" not in readme:
            raise ValueError(f"{name}: upstream license/provenance wording requires review")
        return {"LICENSE": license_text, "README.md": readme}


def capture(fixture_lock, product_lock, evidence):
    """Verify both locked archives and produce a scoped provenance inventory."""
    locks = {"fixture": fixture_lock.read_bytes(), "product": product_lock.read_bytes()}
    report = {"license": LICENSE, "packages": []}
    for scope, name, checksum in PACKAGES:
        require_locked(locks[scope], name, checksum)
        url = f"https://static.crates.io/crates/{name}/{name}-{VERSION}.crate"
        with tempfile.TemporaryDirectory() as tmp:
            archive_path = pathlib.Path(tmp) / "source.crate"
            subprocess.run([
                "curl", "--fail", "--silent", "--show-error", "--location",
                "--proto", "=https", "--proto-redir", "=https",
                "--retry", "2", "--max-time", "120", "--max-filesize", "16777216",
                url, "-o", str(archive_path),
            ], check=True)
            documents = inspect_archive(archive_path.read_bytes(), name, checksum)
        directory = evidence / f"{name}-{VERSION}"
        directory.mkdir(parents=True)
        for filename, data in documents.items():
            (directory / filename).write_bytes(data)
        report["packages"].append({
            "scope": scope, "name": name, "version": VERSION, "source": REGISTRY,
            "archive_url": url, "archive_sha256": checksum,
            "lock_sha256": sha256(locks[scope]),
            "documents": {filename: sha256(data) for filename, data in documents.items()},
        })
    # This inventory records license evidence, not a release or legal determination.
    (evidence / "certificate-license-evidence.json").write_text(
        json.dumps(report, indent=2) + "\n"
    )
    print(f"Verified certificate-data license evidence: {len(report['packages'])} locked archives")


if __name__ == "__main__":
    capture(*map(pathlib.Path, sys.argv[1:]))
