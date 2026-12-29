"""Tie optional Go processes to the dedicated lab process."""

import os
import sys

from scripts.observatory_job import protect_demo_children

# Do not use preexec_fn in an asyncio host with threads. Check for an already dead
# parent after arming PR_SET_PDEATHSIG, then replace the bootstrap in the same PID.
_EXEC = """
import ctypes, os, signal, sys
if ctypes.CDLL(None).prctl(1,signal.SIGKILL,0,0,0) != 0 or os.getppid()!=int(sys.argv[1]):
    sys.exit(1)
os.execv(sys.argv[2],sys.argv[2:])
"""


def guarded(cmd: list[str]) -> list[str]:
    if sys.platform == "win32":
        protect_demo_children()
        return cmd
    if sys.platform != "linux":
        raise RuntimeError("Go sidecars require Windows or Linux")
    return [sys.executable, "-I", "-S", "-c", _EXEC, str(os.getpid()), *cmd]
