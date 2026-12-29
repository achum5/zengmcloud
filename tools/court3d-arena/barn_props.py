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


def check_supports(triangles, foot):
    """Both basket kick strips must bear on wood or the continuation at z=0."""
    tops = triangles[np.all(triangles[:, :, 2] == DROP, axis=1), :, :2]
    for line, direction in ((0, -1), (94, 1)):
        # Work in positive distances behind this baseline.
        local = tops.copy()
        local[:, :, 0] = direction * (local[:, :, 0] - line)
        end = local[np.all(local[:, :, 0] >= END - 1 / POS, axis=1)]
        assert len(end) == 2, (line, "missing basket support")
        lo, hi = end.min(axis=(0, 1)), end.max(axis=(0, 1))
        assert abs(lo[0] - END) <= 1 / POS
        assert hi[0] >= -foot[:, 0].min()
        assert lo[1] <= foot[:, 1].min() and hi[1] >= foot[:, 1].max()
        edges = end[:, 1:] - end[:, :1]
        area = direction * np.linalg.det(edges).sum() / 2
        assert np.isclose(area, np.prod(hi - lo)), (line, area)
        print("basket", line, "bearing area beyond deck (sq ft)", area)
