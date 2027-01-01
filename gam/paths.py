"""Static local checks for M1, assuming a quiescent, user-controlled workspace.

Component checks and SQLite's pathname opens have TOCTOU windows. Do not
delegate these paths to workers. M2a must enforce race-resistant isolation.
"""

import os
from pathlib import Path
import stat


MAX_BYTES = 1024 * 1024


def require(condition):
    if not condition:
        raise ValueError("invalid input")


def checked(value, root=None):
    """Resolve CLI paths relative to cwd without following links or collapsing .."""
    path = Path(value)
    require(value and ".." not in path.parts)
    path = path.absolute()
    require(path.anchor == "/" and (root is None or path.is_relative_to(root)))
    current = Path("/")
    for part in path.parts[1:]:
        current /= part
        try:
            info = current.lstat()
        except FileNotFoundError:
            break
        require(not stat.S_ISLNK(info.st_mode))
    return path


def directory(value, root=None):
    path = checked(value, root)
    require(stat.S_ISDIR(path.lstat().st_mode))
    return path


def absent(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    return False


def regular(info, limit):
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and 0 < info.st_size <= limit)


def read_file(path, limit=MAX_BYTES):
    """Read a component-checked path. Check the open descriptor as well."""
    regular(path.lstat(), limit)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        regular(info, limit)
        data = stream.read(limit + 1)
        require(len(data) == info.st_size)
        return data
