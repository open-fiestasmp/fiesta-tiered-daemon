import json
import os
import re
import stat
import struct
import sys


def directory(parent, name):
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)


def open_root(root):
    if not root.startswith("/") or root == "/" or os.path.normpath(root) != root:
        raise ValueError("invalid root")
    fd = directory(None, "/")
    for part in root.split("/")[1:]:
        child = directory(fd, part)
        os.close(fd)
        fd = child
    return fd


def regular(parent, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("not a regular file")
    return os.fdopen(fd, "rb")


def belongs(name, x, z):
    match = re.fullmatch(r"r\.(-?\d+)\.(-?\d+)\.mca", name)
    if match:
        a, b = map(int, match.groups())
        return name == f"r.{a}.{b}.mca" and (a, b) == (x, z)
    match = re.fullmatch(r"c\.(-?\d+)\.(-?\d+)\.mcc", name)
    if match:
        a, b = map(int, match.groups())
        return name == f"c.{a}.{b}.mcc" and (a // 32, b // 32) == (x, z)
    return False


def identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def main():
    root, dimension, x, z = sys.argv[1:]
    x, z = int(x), int(z)
    if dimension not in ("overworld", "nether", "end") or os.path.realpath(root, strict=True) != root:
        raise ValueError("unsafe root")
    root_fd = open_root(root)
    objects = directory(root_fd, "objects")
    dimension_fd = directory(objects, dimension)
    bundle = directory(dimension_fd, f"r.{x}.{z}")
    with regular(bundle, "manifest.json") as file:
        data = file.read((4 << 20) + 1)
    if not 0 < len(data) <= 4 << 20:
        raise ValueError("invalid manifest size")
    manifest = json.loads(data)
    if (manifest["dimension"], manifest["region_x"], manifest["region_z"]) != (dimension, x, z):
        raise ValueError("wrong bundle")
    files = manifest["files"]
    if not 0 < len(files) <= 4096:
        raise ValueError("invalid member count")
    expected = {}
    for file in files:
        component, name, size = file["component"], file["filename"], file["raw_bytes"]
        if component not in ("region", "entities", "poi") or not belongs(name, x, z) or size <= 0:
            raise ValueError("invalid member")
        members = expected.setdefault(component, {})
        if name in members:
            raise ValueError("duplicate member")
        members[name] = size
    if set(os.listdir(bundle)) != set(expected) | {"manifest.json"}:
        raise ValueError("unexpected bundle entries")
    directories = {}
    for component, members in expected.items():
        fd = directory(bundle, component)
        if set(os.listdir(fd)) != set(members):
            raise ValueError("unexpected component entries")
        directories[component] = fd
    output = sys.stdout.buffer
    output.write(struct.pack(">I", len(data)))
    output.write(data)
    output.flush()
    for member in files:
        with regular(directories[member["component"]], member["filename"]) as file:
            before = os.fstat(file.fileno())
            if before.st_size != member["raw_bytes"]:
                raise ValueError("wrong member size")
            remaining = before.st_size
            while remaining:
                chunk = file.read(min(1 << 20, remaining))
                if not chunk:
                    raise ValueError("short member")
                output.write(chunk)
                remaining -= len(chunk)
            if identity(before) != identity(os.fstat(file.fileno())):
                raise ValueError("member changed")
    output.flush()


if __name__ == "__main__":
    main()
