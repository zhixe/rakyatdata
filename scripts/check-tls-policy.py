#!/usr/bin/env python3
"""Enforce the approved TLS provider policy on resolved Cargo metadata."""

import argparse
import json
import sys
import unittest


def violations(metadata):
    """Return policy failures for every package in the resolved feature graph."""
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = metadata["resolve"]["nodes"]
    errors = []
    rustls_nodes = []
    resolved_names = set()
    forbidden = {"aws-lc-rs", "aws-lc-sys", "native-tls", "openssl", "openssl-sys"}
    if not nodes:
        raise ValueError("Cargo resolve graph is empty")

    for node in nodes:
        name = packages[node["id"]]["name"]
        resolved_names.add(name)
        if name in forbidden:
            errors.append(f"Forbidden TLS dependency: {name}")
        if name == "rustls":
            rustls_nodes.append(node)
            features = set(node["features"])
            if "ring" not in features:
                errors.append(f"Missing ring feature: {node['id']}")
            if features & {"aws_lc_rs", "aws-lc-rs", "fips"}:
                errors.append(f"Forbidden rustls provider feature: {node['id']}")
    if len(rustls_nodes) > 1:
        errors.append("Multiple resolved rustls packages require review")
    if rustls_nodes and "ring" not in resolved_names:
        errors.append("rustls requires a resolved ring package")
    return errors


class PolicyTests(unittest.TestCase):
    """Synthetic negative and positive policy cases, not real Cargo graphs."""

    @staticmethod
    def graph(*entries):
        return {
            "packages": [
                {"id": str(index), "name": name}
                for index, (name, _) in enumerate(entries)
            ],
            "resolve": {
                "nodes": [
                    {"id": str(index), "features": features}
                    for index, (_, features) in enumerate(entries)
                ]
            },
        }

    def test_no_tls(self):
        self.assertEqual(violations(self.graph(("core", []))), [])

    def test_ring(self):
        self.assertEqual(
            violations(self.graph(("rustls", ["ring", "std"]), ("ring", []))),
            [],
        )

    def test_aws_feature(self):
        self.assertTrue(
            violations(self.graph(("rustls", ["ring", "aws_lc_rs"]), ("ring", [])))
        )

    def test_forbidden_package(self):
        for name in ("aws-lc-rs", "aws-lc-sys", "native-tls", "openssl", "openssl-sys"):
            with self.subTest(name=name):
                self.assertTrue(violations(self.graph(("core", []), (name, []))))

    def test_missing_ring_feature(self):
        self.assertTrue(violations(self.graph(("rustls", ["std"]), ("ring", []))))

    def test_missing_ring_package(self):
        self.assertTrue(violations(self.graph(("rustls", ["ring"]))))

    def test_multiple_rustls_packages(self):
        self.assertTrue(
            violations(self.graph(("rustls", ["ring"]), ("rustls", ["ring"]), ("ring", [])))
        )

    def test_empty_graph(self):
        with self.assertRaises(ValueError):
            violations(self.graph())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(PolicyTests)
        return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1

    try:
        metadata = json.load(sys.stdin)
        errors = violations(metadata)
    except (KeyError, TypeError, ValueError) as exc:
        print(f"Invalid Cargo metadata: {exc}", file=sys.stderr)
        return 1
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        return 1
    print("TLS provider policy passed (no TLS dependencies is permitted).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
