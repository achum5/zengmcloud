# A BEARD BRAID WITH ITS BEAD, made in Blender (bpy 5.3 as a Python module):
# python3 tools/heads/beard/braid.py -> public/img/heads/braid.bin
#
# Three strands of beard plaited down (each a curve swept round, fatter at
# the top where it comes out of the beard, thinner to the bottom), a bead
# round it (a band, its edges rounded), and below the bead the loose ends
# splayed out a little. In its own frame: x across, y down (0 its top, 1
# its bottom - the game sizes it), z toward whoever faces him. Each point:
# where (3), which way it faces (3), the way its hair runs there (3), and
# what it is (0 hair, 1 bead) - then the triangles.
import math
import struct
import sys
import os

import bpy
import bmesh
import numpy as np
from mathutils.kdtree import KDTree

OUT = os.path.join(os.path.dirname(__file__), "../../../public/img/heads/braid.bin")

# Its shape (y down 0 - 1; widths as a share of its length).
TOP = 0.0
BEAD = (0.54, 0.70)  # the bead's top and bottom
PLAIT_END = 0.60  # where the plait stops (in the bead)
TIPS = 1.0  # its ends' tips
WIDE = 0.17  # half its width at the top
CROSS = 2.0  # how many times the strands cross on the way down (turns)


def clear():
    bpy.ops.wm.read_factory_settings(use_empty=True)


def strand_path(i, n=64):
    """Strand i of 3 plaited: across and in-out about the braid's middle."""
    ph = 2 * math.pi * i / 3
    pts = []
    for k in range(n + 1):
        t = k / n
        y = TOP + (PLAIT_END + 0.04 - TOP) * t
        a = 2 * math.pi * CROSS * t + ph
        # (Narrower down it.)
        w = WIDE * (1 - 0.35 * t)
        x = math.sin(a) * w
        z = math.sin(2 * a) * w * 0.5
        pts.append((x, y, z))
    return pts


def curve_obj(name, pts, r0, r1):
    cu = bpy.data.curves.new(name, "CURVE")
    cu.dimensions = "3D"
    cu.bevel_depth = 1.0
    cu.bevel_resolution = 1
    cu.resolution_u = 1
    cu.use_fill_caps = True
    sp = cu.splines.new("POLY")
    sp.points.add(len(pts) - 1)
    for k, (x, y, z) in enumerate(pts):
        t = k / (len(pts) - 1)
        # (Blender's frame: x, -z, -y - y down ours, z up its.)
        sp.points[k].co = (x, -z, -y, 1.0)
        sp.points[k].radius = r0 + (r1 - r0) * t
    ob = bpy.data.objects.new(name, cu)
    bpy.context.scene.collection.objects.link(ob)
    return ob


def bead_obj():
    y0, y1 = BEAD
    h = y1 - y0
    r = WIDE * 1.3
    bpy.ops.mesh.primitive_cylinder_add(vertices=16, radius=r, depth=h, location=(0, 0, -(y0 + h / 2)))
    ob = bpy.context.active_object
    ob.scale = (1.0, 0.82, 1.0)
    bev = ob.modifiers.new("bevel", "BEVEL")
    bev.width = h * 0.18
    bev.segments = 3
    bev.limit_method = "ANGLE"
    return ob


def tips_obj():
    """The loose ends below the bead: a few locks, each a tapered curve
    splaying out and down to a point."""
    obs = []
    locks = 9
    for k in range(locks):
        a = 2 * math.pi * (k + 0.5) / locks
        sx = math.cos(a)
        sz = math.sin(a) * 0.7
        pts = []
        n = 8
        for j in range(n + 1):
            t = j / n
            y = BEAD[1] - 0.02 + (TIPS - BEAD[1] + 0.02) * t
            # (Fanning a little out from the bead, then in at its ends.)
            spread = WIDE * (0.4 + 0.35 * math.sin(t * math.pi)) * (0.75 + 0.25 * ((k * 37) % 5) / 4)
            pts.append((sx * spread, y + 0.03 * ((k * 13) % 3) * t, sz * spread))
        obs.append(curve_obj(f"lock{k}", pts, WIDE * 0.2, WIDE * 0.02))
    return obs


def main():
    clear()
    hair = []
    for i in range(3):
        hair.append(curve_obj(f"strand{i}", strand_path(i), WIDE * 0.5, WIDE * 0.34))
    hair += tips_obj()
    bead = bead_obj()
    # To meshes.
    deps = bpy.context.evaluated_depsgraph_get()
    verts, nors, tans, kinds, tris = [], [], [], [], []
    # Each strand's own path, to find which way its hair runs at a point.
    paths = []
    for ob in hair:
        sp = ob.data.splines[0]
        P = np.array([(p.co[0], -p.co[2], -p.co[1]) for p in sp.points])
        paths.append(P)
    for kind, obs in ((0, hair), (1, [bead])):
        for oi, ob in enumerate(obs):
            ev = ob.evaluated_get(deps)
            me = bpy.data.meshes.new_from_object(ev)
            me.transform(ob.matrix_world)
            bm = bmesh.new()
            bm.from_mesh(me)
            bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=1e-5)
            bmesh.ops.triangulate(bm, faces=bm.faces)
            bm.normal_update()
            base = len(verts)
            P = paths[oi] if kind == 0 else None
            if P is not None:
                kd = KDTree(len(P))
                for j, p in enumerate(P):
                    kd.insert(p, j)
                kd.balance()
            for v in bm.verts:
                x, y, z = v.co[0], -v.co[2], -v.co[1]
                nx, ny, nz = v.normal[0], -v.normal[2], -v.normal[1]
                if P is not None:
                    _, j, _ = kd.find((x, y, z))
                    a = P[max(0, j - 1)]
                    b = P[min(len(P) - 1, j + 1)]
                    t = b - a
                    t = t / (np.linalg.norm(t) or 1)
                else:
                    t = np.array([1.0, 0.0, 0.0])
                verts.append((x, y, z))
                nors.append((nx, ny, nz))
                tans.append(tuple(t))
                kinds.append(kind)
            for f in bm.faces:
                tris.append([base + v.index for v in f.verts])
            bm.free()
    V = len(verts)
    print("braid points", V, "triangles", len(tris), file=sys.stderr)
    assert V < 65536
    with open(OUT, "wb") as f:
        f.write(b"BRD1")
        f.write(struct.pack("<II", V, len(tris) * 3))
        for k in range(V):
            f.write(struct.pack("<10f", *verts[k], *nors[k], *tans[k], float(kinds[k])))
        for t in tris:
            f.write(struct.pack("<3H", *t))
    print("wrote", os.path.normpath(OUT), os.path.getsize(OUT), "bytes", file=sys.stderr)


def preview(path):
    # (A look at it from in front and the side, as built.)
    import mathutils
    sc = bpy.context.scene
    sc.render.engine = "CYCLES"
    sc.cycles.device = "CPU"
    sc.cycles.samples = 16
    sc.render.resolution_x = 500
    sc.render.resolution_y = 500
    sun = bpy.data.objects.new("sun", bpy.data.lights.new("sun", "SUN"))
    sun.data.energy = 4
    sun.rotation_euler = (0.6, 0.3, 0.4)
    sc.collection.objects.link(sun)
    world = bpy.data.worlds.new("w")
    world.use_nodes = True
    world.node_tree.nodes["Background"].inputs[1].default_value = 0.6
    sc.world = world
    cam = bpy.data.objects.new("cam", bpy.data.cameras.new("cam"))
    sc.collection.objects.link(cam)
    sc.camera = cam
    cam.data.type = "ORTHO"
    cam.data.ortho_scale = 1.2
    for name, loc, rot in (("front", (0, -3, -0.5), (math.pi / 2, 0, 0)), ("side", (3, 0, -0.5), (math.pi / 2, 0, math.pi / 2))):
        cam.location = loc
        cam.rotation_euler = rot
        sc.render.filepath = path.replace(".png", f"-{name}.png")
        bpy.ops.render.render(write_still=True)


main()
if len(sys.argv) > 1:
    preview(sys.argv[1])
