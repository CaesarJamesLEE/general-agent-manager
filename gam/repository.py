"""Inspect a conservative subset of ordinary local Git layouts as inert data."""

import os
import re

from .paths import absent, checked, directory, read_file, require


def check_config(config):
    # Reject unsupported forms instead of resolving includes, escapes, or paths.
    require(b"\0" not in config)
    section = None
    version = None
    object_format = None
    for line in config.decode("utf-8-sig").split("\n"):
        line = line.strip(" \t\r")
        if not line or line.startswith(("#", ";")):
            continue
        require(not line.endswith("\\") and "\r" not in line)
        if line.startswith("["):
            match = re.fullmatch(r'\[([\w-]+)(?:[ \t]+"[^"\\]*")?\][ \t]*(?:[#;].*)?', line)
            require(match)
            section = match[1].lower()
            require(section not in {"include", "includeif"})
            if section == "extensions":
                # Only the canonical SHA-256 extension is supported in M1.
                require('"' not in line)
            continue
        key, _, value = line.partition("=")
        key = key.strip(" \t").lower()
        require(section and re.fullmatch("[a-z][a-z0-9-]*", key))
        if section == "core":
            require(key != "worktree")
            if key == "bare":
                require(value.strip().lower() in {"false", "no", "off", "0"})
            if key == "repositoryformatversion":
                require(version is None and value.strip() in {"0", "1"})
                version = value.strip()
        elif section == "extensions":
            require(key == "objectformat" and object_format is None
                    and value.strip().lower() == "sha256")
            object_format = "sha256"
    if version in {None, "0"}:
        require(object_format is None)
        return 40
    require(version == "1" and object_format == "sha256")
    return 64


def check_head(meta, oid_length):
    head = read_file(checked(meta / "HEAD"), 1024).removesuffix(b"\n")
    if head.startswith(b"ref: refs/heads/"):
        name = head[len(b"ref: refs/heads/"):].decode("utf-8")
        require(name and not name.endswith(".") and ".." not in name and "@{" not in name)
        require(not re.search(r"[\x00-\x20\x7f~^:?*\[\\]", name))
        for part in name.split("/"):
            require(part and not part.startswith(".") and not part.endswith(".lock"))
        ref = checked(meta / "refs/heads" / name, meta)
        if absent(ref):  # Unborn or packed branch
            return
        head = read_file(ref, 128).removesuffix(b"\n")
    require(len(head) == oid_length and re.fullmatch(b"[0-9a-fA-F]+", head)
            and head != b"0" * oid_length)


def inspect_repo(workspace, value):
    repo = directory(value, workspace)
    require(repo != workspace)
    meta = directory(repo / ".git")
    info = meta.lstat()
    require(info.st_uid == os.geteuid() and not info.st_mode & 0o002)
    directory(meta / "refs")
    directory(meta / "objects")
    for name in ("commondir", "gitdir", "config.worktree", "objects/info/alternates",
                 "objects/info/http-alternates"):
        require(absent(checked(meta / name)))
    for name in ("index", "packed-refs", "objects/pack", "refs/heads"):
        checked(meta / name)
    oid_length = check_config(read_file(checked(meta / "config"), 65536))
    check_head(meta, oid_length)
    return repo
