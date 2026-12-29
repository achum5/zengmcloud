"""The Barn raised deck, feet. Run with Blender for the integrated study.

University game view, 768 x 432, image dated 2022-12-05
https://dxbhsrqyrr690.cloudfront.net/sidearm.nextgen.sites/gophersports.com/images/2022/12/5/Williams_Arena_0096_2zgUQ.JPG
Refinish view, 840 x 630
https://www.woodfloorbusiness.com/news/article/15133982/wood-floor-of-the-week-court-at-storied-university-of-minnesota-venue-gets-rustic-refinish
Nominal two-foot drop from Wisconsin's 2022-02-24 road report
https://uwbadgers.com/news/2022/2/24/mens-basketball-lucas-jordans-turn

Registration below uses each image's near sideline as y=0. The game
view gives 7.16 ft at the near edge and 6.84 ft at the far one. The
refinish gives 7.73 and 8.08 ft at the paint break. The exposed timber
continues to 9.91 ft near camera during refinishing. Don't extend the
playing surface there without a game view confirming that strip.
End estimates from the visible corners span ~6 to 9 ft. Allow for lens
distortion, corner occlusion and a few pixels of picking uncertainty.
Use symmetric rounded midpoints for this study only. Confirm against
2026-27 baseline and bench video before changing the runtime floor,
which currently extends well beyond the drop. Keep its top out of the
static bake. Bench, scorer and courtside chairs need lower origins.
"""

SIDE = 7.5
END = 7.5
DROP = 2.0

# Fit the existing props in the available space, in lower-floor coordinates.
# The shin proxy in props.py sitters() reaches 1.2 + .24 feet forward.
# The table's padded rail projects .08 feet beyond its nominal front.
LEG_REACH = 1.2 + .24
TABLE_FRONT = -SIDE - .08
BENCH_LINE = -SIDE - LEG_REACH - 1.0
ROOM_BOUNDS = (-16, 110, -15, 65)  # extents of barn.outline(0, False)

GAME = [(0, 0, 134, 343), (94, 0, 629, 344), (0, 50, 251, 264),
        (94, 50, 505, 264), (19, 19, 270, 300), (75, 19, 486, 300),
        (19, 31, 284, 284), (75, 31, 474, 284)]
REFINISH = [(47, 0, 431, 419), (47, 50, 423, 210), (0, 31, 72, 267),
            (0, 19, 32, 314), (19, 31, 215, 267), (19, 19, 192, 314),
            (75, 31, 636, 269), (75, 19, 659, 315), (94, 31, 777, 269),
            (94, 19, 819, 315)]


def measure(anchors, pixels):
    """Fit court to photo, then inverse-project only points on the deck."""
    import numpy as np

    rows, target = [], []
    for x, y, u, v in anchors:
        rows.extend([[x, y, 1, 0, 0, 0, -u*x, -u*y],
                     [0, 0, 0, x, y, 1, -v*x, -v*y]])
        target.extend([u, v])
    solution, _, rank, _ = np.linalg.lstsq(rows, target, rcond=None)
    assert rank == 8
    matrix = np.append(solution, 1).reshape(3, 3)
    for u, v in pixels:
        x, y, w = np.linalg.solve(matrix, [u, v, 1])
        yield (round(x/w, 2), round(y/w, 2))


def fascia(face, material):
    """Emit the four exposed sides using bowl.py's face callback."""
    corners = [(-END, -SIDE), (94+END, -SIDE),
               (94+END, 50+SIDE), (-END, 50+SIDE)]
    for (x, y), (u, v) in zip(corners, corners[1:] + corners[:1]):
        face(material, [(x, y, -DROP), (u, v, -DROP), (u, v, 0), (x, y, 0)],
             (v-y, x-u, 0))


def surround(face, front):
    """Join the raised wood to the eight lower banks without a flat floor ring."""
    fascia(face, "fascia")
    # Project each end of each bank onto the nearest edge of the wood.
    # The corners of the wood fall inside the mitres. Split each concave
    # return at the wood corner rather than fanning across the opening.
    def edge(p):
        return (min(94+END, max(-END, p[0])),
                min(50+SIDE, max(-SIDE, p[1])), -DROP)

    def ground(*pts):
        face("tunnelFloor", list(pts), (0, 0, 1))

    for i, (p, q) in enumerate(zip(front, front[1:]+front[:1])):
        a, b = (*p, -DROP), (*q, -DROP)
        u, v = edge(p), edge(q)
        if i % 2 == 0:
            ground(a, b, v, u)
        else:
            corner = (v[0], u[1], -DROP) if i in (1, 5) else (u[0], v[1], -DROP)
            ground(a, b, corner)
            ground(b, v, corner)
            ground(a, corner, u)


def preview():
    import bpy
    from mathutils import Vector

    # Match barn_plan and barn_board's positive-Y study coordinates.
    vertices, faces = [], []

    def collect(name, pts, out):
        a, b, c = map(Vector, pts[:3])
        assert (b-a).cross(c-a).dot(Vector(out)) > 0
        faces.append(tuple(range(len(vertices), len(vertices)+4)))
        vertices.extend(pts)

    fascia(collect, "Case")
    # Surround the live court with four mitred apron panels.
    for i in range(4):
        a, b = vertices[i*4+3], vertices[i*4+2]
        def inside(p):
            return (min(94, max(0, p[0])), min(50, max(0, p[1])), 0)
        collect("Apron", [a, b, inside(b), inside(a)], (0, 0, 1))

    mesh = bpy.data.meshes.new("Barn deck")
    mesh.from_pydata(vertices, [], faces)
    assert not mesh.validate()
    mesh.update()
    obj = bpy.data.objects.new("Barn deck", mesh)
    bpy.context.scene.collection.objects.link(obj)
    assert abs(sum(p.area for p in mesh.polygons[4:]) -
               ((94+2*END)*(50+2*SIDE)-94*50)) < 0.01
    return obj


if __name__ == "__main__":
    game = list(measure(GAME, [(379, 369), (379, 259), (52, 368), (708, 370)]))
    shop = list(measure(REFINISH, [(432, 474), (422, 190), (432, 492),
                                  (80, 190), (765, 192)]))
    print("Game", game, "Refinish", shop)
    for near, far, *_ in (game, shop):
        assert abs(-near[1]-SIDE) < 1 and abs(far[1]-50-SIDE) < 1
    preview()

