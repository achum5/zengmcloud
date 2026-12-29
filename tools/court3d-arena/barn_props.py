"""Validate both Barn furniture exports including all chair instances.

python tools/court3d-arena/barn_props.py /tmp/sideline.bin /tmp/courtside.bin
"""
import sys

import numpy as np

from barn import outline
from barn_deck import DROP, END, SIDE
from propfile import POS, read_props


def check_mesh(path, triangles):
    assert len(triangles)
    # Props use the local floor as zero. At the Barn that is below the
    # wood. Check the full horizontal footprint, even above court height.
    triangles[:, :, 2] -= DROP
    # The sloped chair legs end at floor level on their centerlines.
    # Their frame tubes extend below that by up to the radius.
    assert abs(triangles[:, :, 2].min() + DROP) <= .034 + 1 / POS
    xy = triangles[:, :, :2]
    front = outline(0, False)
    for a, b in zip(front, front[1:] + front[:1]):
        dx, dy = b[0]-a[0], b[1]-a[1]
        inward = np.array([-dy, dx]) / np.hypot(dx, dy)
        dist = (xy-a) @ inward
        assert dist.min() >= -1 / POS, (path, a, b, dist.min())

    # Each triangle must be wholly beyond at least one deck edge. A
    # test on individual corners alone misses faces crossing a return.
    x, y = xy[:, :, 0], xy[:, :, 1]
    gap = np.maximum.reduce([-END-x.max(axis=1), x.min(axis=1)-94-END,
                             -SIDE-y.max(axis=1), y.min(axis=1)-50-SIDE])
    assert gap.min() >= -1 / POS, (path, gap.min(), xy[gap.argmin()])
    print(path, len(triangles), "triangles, minimum deck gap (ft)", gap.min())


if __name__ == "__main__":
    for path in sys.argv[1:]:
        triangles, _ = read_props(path)
        check_mesh(path, triangles)
