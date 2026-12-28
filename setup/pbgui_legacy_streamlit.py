"""Read-only checkout preflight for old PBGui Streamlit installations."""

import hashlib
import os
from pathlib import Path
import re
import stat
import sys


SERVICE = "PBGuiUpdate"

# setup/setup_autostart.sh heredocs from November 2025, with the account
# name replaced by the literal $USER in both paths. No shell code is run.
_LAUNCHERS = {
    "31d285d0f23796f06d8117518c2e310e5bb31c5ccb0ddc00bb5c48f37f5fa934",  # 368f931b
    "f84db9dfee19c1c2dba12a97085add9d47ecca395eef3798234ade2d922100e4",  # 42416a1f
    "3b4d9c231df5608029043df0105bf04bc91876807cec3cbc5d61ca93f5cf9dea",  # 9f044548
    "f92a11fb75028147013efa0bd4be7db3444ec72170fa4bfe90867e100375e6a6",  # f8282af1
}
_BANNER = re.compile(
    rb"\s*(?:nohup: ignoring input\s+)?"
    rb"(?:Collecting usage statistics\. To deactivate, set browser\.gatherUsageStats to false\.\s+)?"
    rb"You can now view your Streamlit app in your browser\.\s+"
    rb"(?:(?:Local|Network|External) )?URL: https?://\S+"
)


def is_legacy_streamlit_file(path: Path) -> bool:
    """Recognise exact launchers and Streamlit log headers without exposing file data."""
    if path.name not in {"start_streamlit.sh", "nohup.out", "streamlit.log"}:
        return False
    try:
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            return False
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
            info = os.fstat(handle.fileno())
            if not os.path.samestat(before, info) or info.st_nlink != 1:
                return False
            data = handle.read(4096)
    except OSError:
        return False
    if path.name == "start_streamlit.sh":
        home = re.search(rb'^cd "(/home/[a-zA-Z0-9_][a-zA-Z0-9._-]*)/pbgui"$', data, re.MULTILINE)
        if not home or info.st_size != len(data) or data.count(home[1] + b"/") != 2:
            return False
        template = data.replace(home[1] + b"/", b"/home/$USER/")
        return hashlib.sha256(template).hexdigest() in _LAUNCHERS
    return _BANNER.match(re.sub(rb"\x1b\[[0-9;]*m", b"", data)) is not None


if __name__ == "__main__":
    for name in sys.argv[1:]:
        if Path(name).name == name and is_legacy_streamlit_file(Path(name)):
            sys.stdout.write("?? " + name + "\n")
