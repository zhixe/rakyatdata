"""Synthetic negative and positive checks for the license evidence collector."""

import importlib.util
import io
import pathlib
import tarfile
import unittest

spec = importlib.util.spec_from_file_location(
    "certificate_license_evidence",
    pathlib.Path(__file__).with_name("capture-certificate-license-evidence.py"),
)
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)

NAME = "webpki-root-certs"
PREFIX = f"{NAME}-{collector.VERSION}/"
DOCUMENTS = {
    "Cargo.toml": f'[package]\nname = "{NAME}"\nversion = "{collector.VERSION}"\nlicense = "{collector.LICENSE}"\n'.encode(),
    "LICENSE": b"Community Data License Agreement test-only text",
    "README.md": b"CCADB test-only provenance",
    "src/lib.rs": b"certificate data must not be copied",
}


def archive_bytes(documents):
    """Produce a disposable archive; no vendor content or network is involved."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for filename, data in documents.items():
            member = tarfile.TarInfo(PREFIX + filename)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return buffer.getvalue()


class CertificateEvidenceTests(unittest.TestCase):
    def test_exact_archive_copies_only_notices(self):
        data = archive_bytes(DOCUMENTS)
        self.assertEqual(
            collector.inspect_archive(data, NAME, collector.sha256(data)),
            {key: DOCUMENTS[key] for key in ("LICENSE", "README.md")},
        )

    def test_rejects_checksum_mismatch(self):
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            collector.inspect_archive(archive_bytes(DOCUMENTS), NAME, "0" * 64)

    def test_rejects_missing_license(self):
        data = archive_bytes({k: v for k, v in DOCUMENTS.items() if k != "LICENSE"})
        with self.assertRaisesRegex(ValueError, "missing or ambiguous LICENSE"):
            collector.inspect_archive(data, NAME, collector.sha256(data))

    def test_rejects_changed_license(self):
        documents = dict(DOCUMENTS)
        documents["Cargo.toml"] = documents["Cargo.toml"].replace(b"CDLA-Permissive-2.0", b"MIT")
        data = archive_bytes(documents)
        with self.assertRaisesRegex(ValueError, "license or identity changed"):
            collector.inspect_archive(data, NAME, collector.sha256(data))

    def test_rejects_changed_lock(self):
        checksum = "a" * 64
        lock = f'[[package]]\nname = "{NAME}"\nversion = "{collector.VERSION}"\nsource = "{collector.REGISTRY}"\nchecksum = "{checksum}"\n'.encode()
        collector.require_locked(lock, NAME, checksum)
        for modified in (lock.replace(b"1.0.12", b"1.0.13"), lock + lock):
            with self.subTest(modified=modified):
                with self.assertRaisesRegex(ValueError, "locked identity changed"):
                    collector.require_locked(modified, NAME, checksum)


if __name__ == "__main__":
    unittest.main()
