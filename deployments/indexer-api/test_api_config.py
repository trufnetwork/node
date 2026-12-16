"""Tests for api_config.py: python3 -m unittest discover -s deployments/indexer-api"""
import base64
import contextlib
import glob
import io
import json
import os
import re
import shutil
import stat
import tempfile
import time
import unittest
from unittest import mock

import api_config

SEED = bytes(range(32))
PUB = bytes(range(32, 64))
SECRETS = {
    "mainnet/indexer_database": "postgresql://FAKE:FAKE@indexer-postgres:5432/indexer?sslmode=disable",
    "mainnet/product_database": "postgresql://FAKE:FAKE@indexer-postgres:5432/bridge_product?sslmode=disable",
    "mainnet/l1_rpc": "https://mainnet-rpc.example/key",
    "testnet/indexer_database": "postgresql://FAKE:FAKE@testnet-indexer-postgres:5432/indexer?sslmode=disable",
    "testnet/product_database": "postgresql://FAKE:FAKE@testnet-indexer-postgres:5432/bridge_product?sslmode=disable",
    "testnet/l1_rpc": "https://hoodi-rpc.example/key",
    "keys/api-20261029/private_key": base64.b64encode(SEED + PUB).decode(),
}
HERE = os.path.dirname(os.path.abspath(__file__))


def load(path):
    with open(path) as f:
        return json.load(f)


def save(path, obj, **kw):
    with open(path, "w") as f:
        json.dump(obj, f, **kw)


class Tty(io.StringIO):
    def isatty(self):
        return True


class ApiConfigTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        # A copy of this directory, with a test public key that matches SECRETS.
        self.src = os.path.join(self.tmp, "src")
        os.makedirs(self.src)
        for name in ("networks.json", "credentials.json", "api-compose.yaml"):
            shutil.copy(os.path.join(HERE, name), self.src)
        cred = os.path.join(self.src, "credentials.json")
        doc = load(cred)
        doc["keys"][0]["public_key"] = base64.b64encode(PUB).decode()
        save(cred, doc)
        patcher = mock.patch.object(api_config, "SRC", self.src)
        patcher.start()
        self.addCleanup(patcher.stop)
        # The live host: the same content, other key order and spacing.
        self.target = os.path.join(self.tmp, "host")
        os.makedirs(os.path.join(self.target, "api"))
        for name, obj in api_config.render(SECRETS.get).items():
            save(os.path.join(self.target, "api", name), obj, sort_keys=True, indent=1)
        shutil.copy(os.path.join(self.src, "api-compose.yaml"), self.target)
        # Stub aws, docker and curl that log their arguments.
        self.bin = os.path.join(self.tmp, "bin")
        os.makedirs(self.bin)
        self.log = os.path.join(self.tmp, "calls.log")
        open(self.log, "w").close()
        self.stub("aws", "exit 1")
        self.stub("docker", 'case "$1" in exec) shift 2; exec "$@" ;; esac')
        self.stub("curl", "exit 0")
        patcher = mock.patch.dict(os.environ, {"PATH": self.bin + os.pathsep + os.environ["PATH"]})
        patcher.start()
        self.addCleanup(patcher.stop)

    def stub(self, name, body):
        path = os.path.join(self.bin, name)
        with open(path, "w") as f:
            f.write('#!/bin/sh\necho "%s $*" >> "%s"\n%s\n' % (name, self.log, body))
        os.chmod(path, 0o755)

    def calls(self):
        with open(self.log) as f:
            return f.read()

    def run_main(self, *argv, stdin="", stdout=None):
        out, err = stdout or io.StringIO(), io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(stdin)), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = api_config.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def host(self, command, secrets=SECRETS):
        return self.run_main(command, "--secrets", "-", "--target", self.target, stdin=json.dumps(secrets))

    def edit_template(self, network, namespaces):
        tmpl = os.path.join(self.src, "networks.json")
        doc = load(tmpl)
        doc["networks"][network]["namespaces"] = namespaces
        save(tmpl, doc)

    def assert_no_secret(self, *texts):
        for text in texts:
            self.assertNotIn("FAKE", text)
            for value in SECRETS.values():
                self.assertNotIn(value, text)

    def test_check_reads_secrets_from_stdin_and_never_calls_aws(self):
        code, out, err = self.host("check")
        self.assertEqual(0, code, err)
        self.assertEqual(3, out.count(": equal"), out)
        self.assertNotIn("aws", self.calls())

    def test_check_names_paths_never_values(self):
        self.edit_template(0, ["chain", "markets", "bridge", "streams"])
        live_path = os.path.join(self.target, "api", "networks.json")
        live = load(live_path)
        live["networks"][1]["indexer_database"] = "postgresql://FAKE:OTHER@x/indexer"
        save(live_path, live)
        code, out, err = self.host("check")
        self.assertEqual(1, code, err)
        self.assertIn("networks[0].namespaces", out)
        self.assertIn("networks[1].indexer_database", out)
        self.assert_no_secret(out, err)

    def test_check_needs_every_secret(self):
        partial = dict(SECRETS)
        del partial["testnet/indexer_database"]
        code, out, err = self.host("check", partial)
        self.assertEqual(2, code)
        self.assertIn("testnet/indexer_database", err)
        self.assert_no_secret(out, err)

    def test_private_key_must_match_public_key(self):
        bad = dict(SECRETS)
        bad["keys/api-20261029/private_key"] = base64.b64encode(SEED + bytes(32)).decode()
        code, out, err = self.host("check", bad)
        self.assertEqual(2, code)
        self.assertIn("does not belong to public_key", err)
        self.assertNotIn(bad["keys/api-20261029/private_key"], out + err)

    def test_extract_reads_the_live_value_at_the_placeholder(self):
        for name, value in SECRETS.items():
            code, out, err = self.run_main("extract", name, "--target", self.target)
            self.assertEqual(0, code, err)
            self.assertEqual(value, out)
        code, out, err = self.run_main("extract", "mainnet/indexer_database", "--target", self.target, stdout=Tty())
        self.assertEqual(2, code)
        self.assertEqual("", out)

    def test_apply_writes_the_change_with_a_backup_and_restarts(self):
        self.edit_template(1, ["chain"])
        code, out, err = self.host("apply")
        self.assertEqual(0, code, err)
        path = os.path.join(self.target, "api", "networks.json")
        self.assertEqual(0o600, stat.S_IMODE(os.stat(path).st_mode))
        self.assertEqual(["chain"], load(path)["networks"][1]["namespaces"])
        self.assertEqual(1, len(glob.glob(path + ".backup_*")))
        self.assertEqual([], glob.glob(os.path.join(self.target, "api", "credentials.json.backup_*")))
        calls = self.calls()
        self.assertIn("docker restart indexer-api", calls)
        self.assertIn("http://localhost:8090/mainnet/v1/capabilities", calls)
        self.assertIn("http://localhost:8090/testnet/v1/capabilities", calls)
        self.assert_no_secret(out, err, calls)
        code, out, err = self.host("apply")
        self.assertEqual(0, code, err)
        self.assertIn("no change", out)

    def test_apply_prints_the_restore_commands_when_the_probe_fails(self):
        self.stub("curl", "exit 7")
        self.edit_template(1, ["chain"])
        with mock.patch.object(api_config, "PROBE_SECONDS", 0):
            code, out, err = self.host("apply")
        self.assertEqual(2, code)
        path = os.path.join(self.target, "api", "networks.json")
        backup = glob.glob(path + ".backup_*")[0]
        self.assertIn("cp -p %s %s" % (backup, path), err)
        self.assertIn("docker restart indexer-api", err)
        self.assertIn("does not answer capabilities for mainnet, testnet", err)

    def test_apply_backs_up_a_secret_file_0600_whatever_its_old_mode(self):
        live = os.path.join(self.target, "api", "credentials.json")
        os.chmod(live, 0o644)
        cred = os.path.join(self.src, "credentials.json")
        doc = load(cred)
        doc["mint_rate_limit"] = 61
        save(cred, doc)
        code, out, err = self.host("apply")
        self.assertEqual(0, code, err)
        backup = glob.glob(live + ".backup_*")[0]
        self.assertEqual(0o600, stat.S_IMODE(os.stat(backup).st_mode))
        self.assertEqual(0o600, stat.S_IMODE(os.stat(live).st_mode))
        self.assertEqual(SECRETS["keys/api-20261029/private_key"], load(backup)["keys"][0]["private_key"])

    def test_a_probe_that_hangs_still_prints_the_restore_commands(self):
        self.stub("curl", "exec sleep 30")
        self.edit_template(1, ["chain"])
        with mock.patch.object(api_config, "PROBE_SECONDS", 0), mock.patch.object(api_config, "PROBE_GRACE", 0):
            code, out, err = self.host("apply")
        self.assertEqual(2, code)
        self.assertIn("curl -fsS -m 1 ", self.calls())
        self.assertIn("does not answer capabilities for mainnet, testnet", err)
        self.assertIn("docker restart indexer-api", err)

    def test_two_slow_probes_share_one_deadline(self):
        self.stub("curl", "exec sleep 30")
        self.edit_template(1, ["chain"])
        start = time.time()
        with mock.patch.object(api_config, "PROBE_SECONDS", 3), mock.patch.object(api_config, "PROBE_GRACE", 0):
            code, out, err = self.host("apply")
        self.assertEqual(2, code)
        self.assertLess(time.time() - start, 5.5)
        limit = {n: int(re.search(r"^curl -fsS -m (\d+) .*/%s/v1/" % n, self.calls(), re.M).group(1))
                 for n in ("mainnet", "testnet")}
        self.assertLess(limit["testnet"], limit["mainnet"], limit)

    def test_apply_recreates_on_a_compose_change_and_removes_a_new_file_on_restore(self):
        self.stub("curl", "exit 7")
        with open(os.path.join(self.src, "api-compose.yaml"), "a") as f:
            f.write("# edited\n")
        save(os.path.join(self.src, "prices.json"), {"tiers": []})
        with mock.patch.object(api_config, "PROBE_SECONDS", 0):
            code, out, err = self.host("apply")
        self.assertEqual(2, code)
        compose = os.path.join(self.target, "api-compose.yaml")
        prices = os.path.join(self.target, "api", "prices.json")
        self.assertEqual(0o644, stat.S_IMODE(os.stat(compose).st_mode))
        self.assertEqual(0o600, stat.S_IMODE(os.stat(prices).st_mode))
        up = "docker compose -f %s up -d --force-recreate" % compose
        self.assertIn(up, self.calls())
        self.assertNotIn("docker restart", self.calls())
        self.assertIn("cp -p %s %s" % (glob.glob(compose + ".backup_*")[0], compose), err)
        self.assertIn("rm %s" % prices, err)
        self.assertIn(up, err)

    def test_secrets_reads_every_parameter_under_the_prefix(self):
        listing = {"Parameters": [{"Name": "/tsn/test/indexer-api/" + k, "Value": v} for k, v in SECRETS.items()]}
        self.stub("aws", "cat <<'EOF'\n%s\nEOF" % json.dumps(listing))
        code, out, err = self.run_main("secrets", "--prefix", "/tsn/test", "--region", "us-east-2", "--profile", "p")
        self.assertEqual(0, code, err)
        self.assertEqual(SECRETS, json.loads(out))
        self.assertIn("aws ssm get-parameters-by-path --path /tsn/test/indexer-api/ --recursive --with-decryption "
                      "--region us-east-2 --output json --profile p", self.calls())
        # The output pipes straight into check.
        code, out, err = self.host("check", json.loads(out))
        self.assertEqual(0, code, err)

    def test_secrets_refuses_a_terminal(self):
        code, out, err = self.run_main("secrets", "--prefix", "/tsn/test", "--region", "us-east-2", stdout=Tty())
        self.assertEqual(2, code)
        self.assertEqual("", out)
        self.assertNotIn("aws", self.calls())

    def test_bridge_contracts_have_positive_start_blocks(self):
        # start_block is read only while a chain's cursor is unseeded; 0 seeds at
        # the finalized head and silently skips the escrow's history. The Go
        # loader does not reject 0, so guard it here before apply.
        rendered = api_config.render(SECRETS.get)["networks.json"]
        for net in rendered["networks"]:
            for contract in net.get("bridge_contracts", []):
                self.assertIn("start_block", contract, contract.get("alias"))
                self.assertGreater(contract["start_block"], 0, contract.get("alias"))


if __name__ == "__main__":
    unittest.main()
