"""Process boundary for the offline lab and its Python children (CPython audit hooks)."""
import os
from pathlib import Path
import socket
import sys
from urllib.parse import unquote, urlsplit

try:
    root = Path(os.environ["ENGINE_LAB_ROOT"]).resolve(strict=True)
    if not (root / ".engine-lab").is_file():
        raise RuntimeError("Missing private laboratory marker")
    sys.dont_write_bytecode = True
except BaseException as error:
    print(f"Lab isolation setup failed: {error}", file=sys.stderr)
    os._exit(78)


def inside(path):
    if isinstance(path, int) or path is None:
        return
    value = Path(os.fsdecode(path)).resolve()
    if value != Path(os.devnull) and not value.is_relative_to(root):
        raise PermissionError("Lab writes must stay inside its temporary root")


def guard(event, args):
    if event in {"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyaddr"}:
        raise PermissionError("DNS disabled in offline lab")
    if event in {"socket.connect", "socket.bind", "socket.sendto", "socket.sendmsg"}:
        if args[0].family in (socket.AF_INET, socket.AF_INET6):
            if event in {"socket.bind", "socket.connect"} and os.environ.get("ENGINE_LAB_LOOPBACK") == "1" and args[0].family == socket.AF_INET and args[1][0] == "127.0.0.1":
                return
            raise PermissionError("IP networking disabled in offline lab")
    if event == "sqlite3.connect":
        path = os.fsdecode(args[0])
        if path != ":memory:":
            if path.startswith("file:"):
                path = unquote(urlsplit(path).path)
            inside(path)
    if event == "open" and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
        inside(args[0])
    if event in {"os.mkdir", "os.remove", "os.rmdir", "os.chmod", "os.truncate"}:
        inside(args[0])
    if event in {"os.rename", "os.link"}:
        inside(args[0])
        inside(args[1])
    if event == "os.symlink":
        inside(args[1])
    if event == "os.system":
        raise PermissionError("Shell commands disabled in offline lab")
    if event == "subprocess.Popen" and Path(os.fsdecode(args[0])).resolve() != Path(sys.executable).resolve():
        repo = str(Path(__file__).resolve().parents[2])
        prefix = ["/usr/bin/git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", repo]
        allowed = [prefix + tail for tail in (["rev-parse", "HEAD", "HEAD^{tree}"],
                                                ["status", "--porcelain=v1", "--ignore-submodules=all"])]
        if args[0] == "/usr/bin/git" and args[1] in allowed:
            return
        raise PermissionError("Only the isolated interpreter or fixed read-only revision checks may run")


sys.addaudithook(guard)
os.environ["ENGINE_LAB_GUARDED"] = "1"
