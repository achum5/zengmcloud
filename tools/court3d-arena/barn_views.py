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
from barn import building

HEAD = 2.85
SEAT = 1.45


def check():
    deck = building()["DECKS"]
    vertices, polygons, materials = [], [], []
    for panel in deck["panels"]:
        start = len(vertices)
        vertices.extend(panel["pts"])
        polygons.append(tuple(range(start, len(vertices))))
        materials.append(panel["mat"])
    tree = BVHTree.FromPolygons(vertices, polygons)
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
