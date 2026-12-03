"""Isolated stdlib-only credential client, invoked by absolute path, not through the checkout."""

import os
import socket
import sys


def fetch(repository: str) -> str:
    """Authenticate to the inherited task endpoint. EOF means no credential is available."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(30)
        sock.connect(os.environ["AGENTFLOW_PUSH_SOCKET"])
        sock.sendall(f"{os.environ['AGENTFLOW_PUSH_KEY']}\n{repository}\n".encode())
        with sock.makefile("rb") as stream:
            line = stream.readline(65536)
    if not line.endswith(b"\n") or not line[:-1].isascii() or not line[:-1].strip():
        raise ValueError
    return line[:-1].decode("ascii")


def main() -> int:
    git = sys.argv[1] == "git"
    if git and sys.argv[2] != "get":
        return 0  # Never store the credential on approve/reject.
    try:
        repo = os.environ["AGENTFLOW_PUSH_REPO"]
        if git:
            fields = dict(line.rstrip("\n").split("=", 1) for line in sys.stdin if line.strip())
            host, path = fields.get("host", ""), fields.get("path", "")
            if (
                fields.get("protocol") != "https"
                or not host.isascii() or host.lower() not in ("github.com", "github.com:443")
                or not path.isascii() or path.lower() not in (repo.lower(), repo.lower() + ".git")
                or fields.get("username", "x-access-token") != "x-access-token"
            ):
                raise ValueError
        token = fetch(repo)
        if git:
            print(f"username=x-access-token\npassword={token}")
        else:
            os.execve(sys.argv[2], sys.argv[2:], os.environ | {"GH_TOKEN": token})
        return 0
    except (OSError, ValueError, KeyError):
        if git:
            print("quit=true")  # Stop even if Git has other ways to prompt for a password.
        print("Task GitHub credential unavailable", file=sys.stderr)
        return 1 if not git else 0  # Git ignores output from unsuccessful helpers.


if __name__ == "__main__":
    sys.exit(main())
