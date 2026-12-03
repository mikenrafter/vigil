"""Observe transcript opens while one real Vigil command runs (Linux inotify)."""
import ctypes
import json
import os
import select
import subprocess
import sys

transcript, *command = sys.argv[1:]
libc = ctypes.CDLL(None, use_errno=True)
fd = libc.inotify_init1(os.O_CLOEXEC)
if fd < 0:
    raise OSError(ctypes.get_errno(), "inotify_init1")
try:
    if libc.inotify_add_watch(fd, os.fsencode(transcript), 0x20) < 0:  # IN_OPEN
        raise OSError(ctypes.get_errno(), "inotify_add_watch")
    result = subprocess.run(command, check=True, capture_output=True, timeout=15)
    print(json.dumps({"opened": bool(select.select([fd], [], [], 0)[0]),
                      "report": json.loads(result.stdout)}))
finally:
    os.close(fd)
