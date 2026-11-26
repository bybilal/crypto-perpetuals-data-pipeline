"""Run the public test suite or a twenty-contract demonstration in a disposable offline store."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

REPO = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["test", "demo"])
    args, extra = parser.parse_known_args()
    if args.action == "demo" and extra:
        parser.error("the demo takes no additional arguments")
    with tempfile.TemporaryDirectory(prefix="engine-v2-tests-") as temporary:
        root = Path(temporary).resolve()
        (root / ".engine-lab").touch()
        install = root / "installation"
        for folder in ("data/raw", "data/db", "data/state", "logs"):
            (install / folder).mkdir(parents=True, exist_ok=True)
        (root / "tmp").mkdir()
        if args.action == "test":
            openssl = shutil.which("openssl")
            if not openssl:
                parser.error("OpenSSL is required for the suite's temporary local TLS certificate")
            tls = root / "tls"
            tls.mkdir(mode=0o700)
            config = tls / "openssl.cnf"
            config.write_text(
                "[req]\nprompt=no\ndistinguished_name=subject\nx509_extensions=local\n"
                "[subject]\nCN=fapi.binance.com\n[local]\nsubjectAltName=DNS:fapi.binance.com\n"
                "basicConstraints=critical,CA:TRUE\n"
            )
            subprocess.run([openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-days", "1", "-config", str(config), "-keyout", str(tls / "server.key"),
                            "-out", str(tls / "server.crt")], check=True, stdout=subprocess.DEVNULL,
                           stderr=subprocess.PIPE)
        env = os.environ.copy()
        for key in ("ENGINE_LAB_GUARDED", "ENGINE_LAB_LOOPBACK", "LIFECYCLE_TEST_SNAPSHOT",
                    "OBSERVATORY_DB", "OBSERVATORY_PREVIEW_DIR", "COINGECKO_DEMO_API_KEY",
                    "PYTEST_ADDOPTS", "PYTEST_PLUGINS", "PYTHONOPTIMIZE"):
            env.pop(key, None)
        env.update(ENGINE_LAB_ROOT=str(root), CRYPTO_PIPELINE_ROOT=str(install),
                   OBSERVATORY_OPERATIONS_ROOT=str(install), TMPDIR=str(root / "tmp"),
                   PYTHONDONTWRITEBYTECODE="1", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
                   PYTHONPATH=os.pathsep.join(str(REPO / d) for d in ("lab/guard", "src", "lab")))
        if args.action == "test":
            command = ["-m", "pytest", "-q", "-p", "no:cacheprovider", *(extra or ["tests"])]
        else:
            env["ENGINE_LAB_LOOPBACK"] = "1"
            command = ["lab/fleet_demo.py"]
        return subprocess.run([sys.executable, *command], cwd=REPO, env=env).returncode


if __name__ == "__main__":
    raise SystemExit(main())
