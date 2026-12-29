"""Check the Barn's deck panels from seating positions, before baking.

blender -b --factory-startup --python-exit-code 1 -P tools/court3d-arena/barn_views.py
Uses the seated head height in nearRows.ts, not a human eye measurement.
Checks the architectural panels only. Rails, columns, people, basket props
and the separately exported board are not included.
"""
import os
import sys
from collections import Counter

from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from barn import building, outline
from barn_deck import DROP, END, SIDE

HEAD = 2.85
SEAT = 1.45


def check(raised=False):
    spec = building(raised=raised)
    deck = spec["DECKS"]
    vertices, polygons, materials = [], [], []
    for panel in deck["panels"]:
        start = len(vertices)
        vertices.extend(panel["pts"])
        polygons.append(tuple(range(start, len(vertices))))
        materials.append(panel["mat"])
    tree = BVHTree.FromPolygons(vertices, polygons)
    if raised:
        assert spec["FLOOR_RING"] is None
        # Tile the space between the wood and lower banks exactly once.
        front = outline(0, False)
        area = sum(x*v-y*u for (x, y), (u, v) in
                   zip(front, front[1:]+front[:1])) / 2
        footprint = (94+2*END)*(50+2*SIDE)
        total = 0
        for panel in deck["panels"]:
            pts = panel["pts"]
            if not all(z == -DROP for x, y, z in pts):
                continue
            for i in range(1, len(pts)-1):
                a, b, c = map(Vector, (pts[0], pts[i], pts[i+1]))
                cross = (b-a).cross(c-a).z
                assert cross > 0, pts
                total += cross / 2
                mid = (a+b+c)/3
                hit, _, _, _ = tree.ray_cast((mid.x, mid.y, 1), (0, 0, -1))
                assert hit is not None and abs(hit.z+DROP) < .001
        assert abs(total-(area-footprint)) < .01, total
        for dx, dy, reach in [(1, 0, 47+END), (0, 1, 25+SIDE)]:
            for sign in (-1, 1):
                ray = Vector((dx*sign, dy*sign, 0))
                start = Vector((47, 25, -DROP/2)) + ray*(reach+1)
                _, _, index, distance = tree.ray_cast(start, -ray)
                assert index is not None and materials[index] == "fascia"
                assert abs(distance-1) < .001
        print("Lower perimeter area (sq ft):", total)
    targets = {"center": (47, 25, 0), "left": (5.25, 25, 10),
               "right": (88.75, 25, 10)}
    blocked = Counter()
    for x, y, z, *_ in deck["placedSeats"]:
        head = Vector((x, y, z + HEAD))
        # Start just above the tread to avoid hitting the tread itself.
        foot = Vector((x, y, z - SEAT + .01))
        for name, origin, end in [("clearance", foot, head)] + [
                (name, head, Vector(pt)) for name, pt in targets.items()]:
            ray = end - origin
            _, _, index, _ = tree.ray_cast(origin, ray, ray.length)
            if index is None:
                continue
            if name == "clearance":
                raise ValueError((x, y, z, materials[index]))
            blocked[name, materials[index]] += 1
    print(len(deck["placedSeats"]), "seats, blocked rays:", dict(blocked))
    if blocked:
        raise ValueError(f"Deck intercepts court sightlines: {dict(blocked)}")


if __name__ == "__main__":
    check()
    check(raised=True)
