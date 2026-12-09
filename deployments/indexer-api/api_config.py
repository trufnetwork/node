#!/usr/bin/env python3
"""Renders the v1 API's config files for the indexer host.

networks.json and credentials.json next to this script are the files that
`kwil-indexer serve` reads, and api-compose.yaml runs it. A string value of
the form {{ssm:<name>}} is a secret, kept as the SSM SecureString
<prefix>/indexer-api/<name>. The host has no SSM access: the secrets are read
on the operator's machine and reach the host through a pipe.

On the operator's machine, with AWS credentials:
  secrets        write every parameter under <prefix>/indexer-api/ to stdout
                 as one JSON object {name: value}. Refuses to print to a
                 terminal.

On the host, as root, with the output of secrets on stdin (--secrets -):
  check          compare the rendered files with the ones the host runs;
                 prints only "equal" or the JSON paths that differ. Exit 0
                 when all are equal, 1 when any differs, 2 on an error.
  apply          the same, then write what differs (with a backup), restart
                 indexer-api and wait for it. Writes nothing when all are
                 equal.
  extract NAME   print the live value at the position of {{ssm:NAME}}, for a
                 pipe into scripts/ssm-secrets.sh put-api-secret. Refuses to
                 print to a terminal, but through ssh the host sees no
                 terminal: keep the pipe in place.

For example:
  python3 api_config.py secrets --prefix /tsn/prod --region us-east-2 |
    ssh <host> 'sudo python3 <dir>/api_config.py check --secrets -'
"""
import argparse
import base64
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
import time

PLACEHOLDER = re.compile(r"^\{\{ssm:([a-z0-9_-]+(?:/[A-Za-z0-9_.-]+)*)\}\}$")
SRC = os.path.dirname(os.path.abspath(__file__))
TARGET = "/home/ec2-user/indexer"
CONTAINER = "indexer-api"
PORT = 8090
PROBE_SECONDS = 60
# Extra seconds a probe's docker exec gets beyond curl's own limit.
PROBE_GRACE = 5


class Fail(Exception):
    pass


def templates():
    names = sorted(os.path.basename(p) for p in glob.glob(os.path.join(SRC, "*.json")))
    if "networks.json" not in names or "credentials.json" not in names:
        raise Fail("%s must hold networks.json and credentials.json" % SRC)
    out = {}
    for name in names:
        with open(os.path.join(SRC, name), encoding="utf-8") as f:
            out[name] = json.load(f)
    return out


def walk(obj, path=()):
    """Yields (path, value) for every string in obj."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield from walk(v, path + (k,))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from walk(v, path + (i,))
    elif isinstance(obj, str):
        yield path, obj


def show(path):
    s = ""
    for p in path:
        s += "[%d]" % p if isinstance(p, int) else ("." if s else "") + p
    return s or "(top)"


def substitute(obj, fetch):
    if isinstance(obj, dict):
        return {k: substitute(v, fetch) for k, v in obj.items()}
    if isinstance(obj, list):
        return [substitute(v, fetch) for v in obj]
    if isinstance(obj, str):
        m = PLACEHOLDER.match(obj)
        if m:
            return fetch(m.group(1))
        if "{{" in obj:
            raise Fail("malformed placeholder")
    return obj


def ssm_secrets(prefix, region, profile):
    """Every parameter under <prefix>/indexer-api/, decrypted, keyed by its
    name below that path."""
    path = prefix.rstrip("/") + "/indexer-api/"
    cmd = ["aws", "ssm", "get-parameters-by-path", "--path", path, "--recursive",
           "--with-decryption", "--region", region, "--output", "json"]
    if profile:
        cmd += ["--profile", profile]
    r = subprocess.run(cmd, stdout=subprocess.PIPE, universal_newlines=True)
    if r.returncode != 0:
        raise Fail("could not read the parameters under %s" % path)
    out = {p["Name"][len(path):]: p["Value"] for p in json.loads(r.stdout)["Parameters"]}
    if not out:
        raise Fail("no parameter under %s" % path)
    return out


def read_secrets(stream):
    raw = stream.read()
    if not raw.strip():
        raise Fail("no secrets on stdin; pipe in the output of the secrets command")
    doc = json.loads(raw)
    if not isinstance(doc, dict) or not all(isinstance(v, str) for v in doc.values()):
        raise Fail("stdin must hold one JSON object of strings, as the secrets command writes")

    def fetch(name):
        if not doc.get(name):
            raise Fail("the secrets on stdin have no value for %s" % name)
        return doc[name]
    return fetch


def check_signer(doc):
    """The private key's stored public half must equal public_key (serve
    refuses to start otherwise)."""
    for key in doc.get("keys", []):
        if key.get("private_key") is None:
            continue
        try:
            priv = base64.b64decode(key["private_key"], validate=True)
            pub = base64.b64decode(key.get("public_key") or "", validate=True)
        except ValueError:
            raise Fail("key %s: a key is not standard base64" % key.get("kid"))
        if len(priv) != 64 or len(pub) != 32 or priv[32:] != pub:
            raise Fail("key %s: the private key does not belong to public_key" % key.get("kid"))


def render(fetch):
    out = {}
    for name, tmpl in templates().items():
        out[name] = substitute(tmpl, fetch)
    check_signer(out["credentials.json"])
    return out


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def diff_paths(a, b, path=()):
    if type(a) is not type(b):
        return [path]
    if isinstance(a, dict):
        out = []
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                out.append(path + (k,))
            else:
                out += diff_paths(a[k], b[k], path + (k,))
        return out
    if isinstance(a, list):
        if len(a) != len(b):
            return [path]
        out = []
        for i, (x, y) in enumerate(zip(a, b)):
            out += diff_paths(x, y, path + (i,))
        return out
    return [] if a == b else [path]


def compare(target, rendered):
    """Returns {relative path: (new bytes, mode, None|[differing paths])};
    None means equal."""
    out = {}
    for name, obj in rendered.items():
        rel = os.path.join("api", name)
        live_path = os.path.join(target, rel)
        diffs = ["missing"]
        if os.path.exists(live_path):
            with open(live_path, encoding="utf-8") as f:
                live = json.load(f)
            diffs = None if canonical(live) == canonical(obj) else [show(p) for p in diff_paths(live, obj)]
        out[rel] = ((json.dumps(obj, indent=2, ensure_ascii=False) + "\n").encode(), 0o600, diffs)
    with open(os.path.join(SRC, "api-compose.yaml"), "rb") as f:
        compose = f.read()
    live_compose = os.path.join(target, "api-compose.yaml")
    diffs = ["missing"]
    if os.path.exists(live_compose):
        with open(live_compose, "rb") as f:
            diffs = None if f.read() == compose else ["bytes"]
    out["api-compose.yaml"] = (compose, 0o644, diffs)
    return out


def report(changes):
    for rel, (_, _, diffs) in sorted(changes.items()):
        print("%s: %s" % (rel, "equal" if diffs is None else "differs at " + ", ".join(diffs)))
    return any(d is not None for _, _, d in changes.values())


def write(path, data, mode, stamp):
    """Writes data to path with mode, keeping the old file as a backup with
    the same mode, whatever the old file's own mode was."""
    backup = None
    if os.path.exists(path):
        backup = "%s.backup_%s" % (path, stamp)
        with open(path, "rb") as f:
            old = f.read()
        with os.fdopen(os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode), "wb") as f:
            os.fchmod(f.fileno(), mode)
            f.write(old)
        print("backed up %s" % backup)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as f:
            os.fchmod(f.fileno(), mode)
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise
    return backup


def probe(network, seconds):
    """True when the network answers capabilities within seconds; a probe
    that hangs counts as a failure."""
    try:
        return subprocess.run(
            ["docker", "exec", CONTAINER, "curl", "-fsS", "-m", str(seconds), "-o", "/dev/null",
             "http://localhost:%d/%s/v1/capabilities" % (PORT, network)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            timeout=seconds + PROBE_GRACE).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def restart_command(target, compose_changed):
    """Compose may see no change in an edited compose file, so recreate."""
    if compose_changed:
        compose = os.path.join(target, "api-compose.yaml")
        return ["docker", "compose", "-f", compose, "up", "-d", "--force-recreate"]
    return ["docker", "restart", CONTAINER]


def restart(target, compose_changed, networks):
    cmd = restart_command(target, compose_changed)
    if subprocess.run(cmd).returncode != 0:
        raise Fail("%s failed" % " ".join(cmd))
    deadline = time.time() + PROBE_SECONDS
    pending = list(networks)
    while True:
        # Each probe gets what is left of the deadline (at least a second, so
        # every network is tried once), not what was left when the pass began.
        pending = [n for n in pending if not probe(n, max(1, int(deadline - time.time())))]
        if not pending or time.time() >= deadline:
            break
        time.sleep(2)
    if pending:
        raise Fail("indexer-api does not answer capabilities for %s; see docker logs %s"
                   % (", ".join(pending), CONTAINER))
    print("indexer-api answers capabilities for %s" % ", ".join(networks))


def extract(target, name):
    if sys.stdout.isatty():
        raise Fail("refusing to print a secret to a terminal; pipe it into "
                   "scripts/ssm-secrets.sh put-api-secret")
    for file, tmpl in templates().items():
        for path, value in walk(tmpl):
            m = PLACEHOLDER.match(value)
            if not m or m.group(1) != name:
                continue
            with open(os.path.join(target, "api", file), encoding="utf-8") as f:
                live = json.load(f)
            for p in path:
                try:
                    live = live[p]
                except (KeyError, IndexError, TypeError):
                    raise Fail("%s has nothing at %s" % (file, show(path)))
            if not isinstance(live, str) or not live:
                raise Fail("%s has no string at %s" % (file, show(path)))
            sys.stdout.write(live)
            return
    raise Fail("no template uses {{ssm:%s}}" % name)


def apply(target, rendered, changes):
    os.makedirs(os.path.join(target, "api"), mode=0o700, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%SZ", time.gmtime())
    compose_changed = changes["api-compose.yaml"][2] is not None
    networks = [n["id"] for n in rendered["networks.json"]["networks"]]
    restore = []
    try:
        for rel, (data, mode, diffs) in sorted(changes.items()):
            if diffs is not None:
                path = os.path.join(target, rel)
                backup = write(path, data, mode, stamp)
                restore.append("cp -p %s %s" % (backup, path) if backup else "rm %s" % path)
        restart(target, compose_changed, networks)
    except (Fail, OSError):
        if restore:
            sys.stdout.flush()
            restore.append(" ".join(restart_command(target, compose_changed)))
            print("To go back to the old files, run as root:\n  " + "\n  ".join(restore), file=sys.stderr)
        raise


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    p = sub.add_parser("secrets", help="on the operator's machine: write the secrets to stdout")
    p.add_argument("--prefix", required=True, help="SSM prefix of the stack, such as /tsn/prod")
    p.add_argument("--region", required=True, help="AWS region of the parameters, such as us-east-2")
    p.add_argument("--profile", help="AWS CLI profile")
    for name in ("check", "apply"):
        p = sub.add_parser(name, help="on the host: %s the rendered files" % name)
        p.add_argument("--secrets", required=True, choices=["-"],
                       help="'-': read the output of the secrets command from stdin")
        p.add_argument("--target", default=TARGET, help="directory holding api/ and api-compose.yaml")
    p = sub.add_parser("extract", help="on the host: print one live secret into a pipe")
    p.add_argument("name", help="the placeholder name, such as mainnet/indexer_database")
    p.add_argument("--target", default=TARGET, help="directory holding api/")
    args = ap.parse_args(argv)
    try:
        if args.command == "secrets":
            if sys.stdout.isatty():
                raise Fail("refusing to print secrets to a terminal; pipe them into check or apply")
            json.dump(ssm_secrets(args.prefix, args.region, args.profile), sys.stdout)
            return 0
        if args.command == "extract":
            extract(args.target, args.name)
            return 0
        rendered = render(read_secrets(sys.stdin))
        changes = compare(args.target, rendered)
        differs = report(changes)
        if args.command == "check":
            return 1 if differs else 0
        if not differs:
            print("no change")
            return 0
        apply(args.target, rendered, changes)
        return 0
    except (Fail, OSError, ValueError, KeyError) as e:
        sys.stdout.flush()
        print("api_config: %s" % e, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
