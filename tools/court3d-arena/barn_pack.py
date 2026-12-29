"""Stage Barn lower-floor furniture for the production GPU piece cutter.

python barn_pack.py RAW_DIR OUT_DIR MESHOPTIMIZER_PROJECT
Use fresh BARN_DECK_CHECK=1 Blender outputs named sideline, courtside
and extras (bin and -light.png). The input files stay in local space.
"""
from pathlib import Path
import shutil
import struct
import subprocess
import sys

import numpy as np

from barn_deck import DROP
from barn_props import check_mesh
from propfile import read_props


def lower(raw, target):
    data = bytearray(raw.read_bytes())
    magic, ver, nv, solid, clear, unit, _, size, _, flags, kinds, n = struct.unpack_from(
        "<4sIIIIffIIIII", data)
    assert magic == b"PROP" and ver == 2 and not flags and size in (2, 4)
    offset = 48 + nv * 20
    indices = np.frombuffer(data, dtype=f"<u{size}", offset=offset, count=n)
    table = offset + ((n * size + 3) // 4) * 4
    count = sum(struct.unpack_from("<I", data, table + i * 12 + 8)[0]
                for i in range(kinds))
    start = table + kinds * 12
    assert start + count * 12 == len(data), "expected an uncut Blender export"
    # Fixed vertices are in arena space. Repeated chair meshes are local
    # to their instance. Translate the origin of each copy exactly once.
    fixed = np.unique(indices[:solid + clear])
    assert not np.intersect1d(fixed, indices[solid + clear:]).size
    vertices = np.frombuffer(data, "<i2", nv * 4, 48).reshape(-1, 4)
    copies = np.frombuffer(data, "<i2", count * 6, start).reshape(-1, 6)
    shift = round(DROP / unit)
    assert shift * unit == DROP
    vertices[fixed, 2] -= shift
    copies[:, 2] -= shift
    target.write_bytes(data)


def pack(src, out, lib):
    out.mkdir(parents=True, exist_ok=True)
    files = []
    for name in ("sideline", "courtside", "extras"):
        raw = src / f"{name}.bin"
        target = out / f"barn-{name}.bin"
        expected, _ = read_props(raw)
        check_mesh(name, expected)  # also moves the reference to world space
        lower(raw, target)
        actual, _ = read_props(target)
        np.testing.assert_allclose(actual, expected, atol=1e-6, rtol=0)
        shutil.copyfile(src / f"{name}-light.png", out / f"barn-{name}-light.png")
        files.append(target)
    # Cut after translation so culling boxes use the same frame as the GPU.
    subprocess.run(["node", Path(__file__).with_name("propsPieces.mjs"), lib, *files],
                   check=True)


if __name__ == "__main__":
    pack(*map(Path, sys.argv[1:]))
