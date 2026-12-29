"""Blender preflight for the Barn's lower-floor props before light baking.

BARN_DECK_CHECK=1 blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/barn_mesh_check.py
"""
import os
from pathlib import Path
import runpy
import sys

import numpy as np

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root))
from barn_props import check_mesh
from propbake import corners, kinds_of, spread

if os.getenv("EXPORT") or os.getenv("FLOOR_LIGHT") or os.getenv("PREVIEW"):
    raise ValueError("Run geometry preflight without export or preview settings")

for group in ("sideline", "courtside", "extras"):
    os.environ["SET"] = group
    source = "extras.py" if group == "extras" else "props.py"
    parts = runpy.run_path(str(root / source))
    mesh = parts["me"]
    kinds = kinds_of(mesh)
    vertices, _, faces = corners(mesh)
    fixed = vertices[kinds[faces] < 0]
    instances, _ = spread(mesh, kinds, parts["COPIES"], {})
    repeated, _, _ = corners(instances.data)
    check_mesh(group, np.concatenate((fixed, repeated)))
