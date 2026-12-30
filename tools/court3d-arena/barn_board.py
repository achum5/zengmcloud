"""The Barn centerhung, local feet, for comparison with gpu/scoreboard.ts.
Run blender -b --factory-startup -P barn_board.py. Call build(bottom) in a
court scene once the bottom elevation is known. Keep out of the static bowl
bake, since the game draws live boards separately.

2012 announced Williams video face 13 ft 8 by 11 ft 7 (not Mariucci).
https://www.cbsnews.com/minnesota/news/new-scoreboards-coming-to-williams-mariucci-arenas/
https://gophersports.com/news/2012/5/24/Gophers_to_Improve_Sights_and_Sounds_at_Mariucci_Williams_Arena

Front elevation from MPR's Feb 28 2024 photo, displayed at 1536 x 1024,
crop (420,0)-(940,410). Main active face roughly x=130..380, y=104..314.
Reading down its center, crown LED to y=38 (top clipped), title 56..88,
shoulders 98..320, lower LED 331..366. Shoulder spans ~390 and ~300 px.
https://www.mprnews.org/story/2025/04/03/university-minnesota-naming-rights-williams-arena
Low and oblique views for closed base, corner breaks, four faces and bands
https://bustingbrackets.com/2018/07/29/ncaa-basketball-30-best-arena-atmospheres-in-college-hoops/
https://www.fox9.com/sports/gophers-exploring-getting-name-partner-for-williams-arena

Only the active face uses published dimensions. Other proportions are a
front projection approximation, including equal end widths, bevels and
minimum crown height. Verify against 2026-27 footage before runtime use.
Material slots mark live surfaces. No baked sponsors, logos or score.
"""
from math import cos, pi, sin

WIDTH = 13 + 8 / 12
HEIGHT = 11 + 7 / 12
DX = WIDTH / 250
DZ = HEIGHT / 210


def build(bottom):
    import bpy

    collection = bpy.data.collections.new("Barn | Centerhung study")
    bpy.context.scene.collection.children.link(collection)
    materials = {}
    for key, color in {
        "Case": (0.014, 0.016, 0.024, 1),
        "Maroon": (0.23, 0.012, 0.027, 1),
        "Video": (0.085, 0.105, 0.15, 1),
        "Title": (0.63, 0.38, 0.018, 1),
        "Ribbon": (0.48, 0.44, 0.44, 1),
    }.items():
        mat = bpy.data.materials.new("Barn " + key)
        mat.diffuse_color = color
        materials[key] = mat

    def mesh(name, vertices, faces, material):
        data = bpy.data.meshes.new(name)
        data.from_pydata(vertices, [], faces)
        assert not data.validate()
        data.update()
        data.materials.append(materials[material])
        obj = bpy.data.objects.new(name, data)
        collection.objects.link(obj)

    geometry(bottom, mesh)
    return collection


def geometry(bottom, mesh):
    def point(side, x, depth, y):
        angle = side * pi / 2
        return (47 + DX * (x*cos(angle) + depth*sin(angle)),
                25 + DX * (x*sin(angle) - depth*cos(angle)),
                bottom + (370-y)*DZ)

    def band(name, material, low, high):
        # Sections in bottom-to-top order. Each corner is clipped.
        vertices = [point(side, x, radius, y)
                    for y, radius, half in (low, high)
                    for side in range(4) for x in (-half, half)]
        faces = [tuple(reversed(range(8))), tuple(range(8, 16))]
        for i in range(8):
            j = (i+1) % 8
            faces.append((i, j, j+8, i+8))
        mesh(name, vertices, faces, material)

    band("Base", "Case", (370, 149, 130), (366, 152, 132))
    band("Lower LED", "Ribbon", (366, 152, 132), (331, 152, 132))
    band("Chin", "Case", (331, 152, 132), (320, 157, 150))
    band("Shoulders", "Maroon", (320, 157, 150), (98, 206, 195))
    band("Lintel", "Case", (98, 206, 195), (88, 222, 198))
    band("Venue name", "Title", (88, 222, 198), (56, 222, 198))
    band("Header", "Case", (56, 222, 198), (38, 229, 208))
    band("Upper LED", "Ribbon", (38, 229, 208), (0, 229, 208))

    for side in range(4):
        # Inset video surface on the sloped shoulder. Preserve the actual
        # length along the slope rather than using it as the vertical drop.
        slope = 49 * DX / (222 * DZ)
        half = 105 / (1 + slope**2)**0.5
        for label, mat, width, h, gap in (
            ("Bezel", "Case", 130, 110, 1),
            ("Screen", "Video", 125, half, 2),
        ):
            verts = [point(side, x, 157 + (320-y)*49/222 + gap, y)
                     for x, y in ((-width, 209+h), (width, 209+h),
                                  (width, 209-h), (-width, 209-h))]
            mesh(f"{label} {side}", verts, [(0, 1, 2, 3)], mat)


def live(face, region, sides, rod):
    """The same profiles with the game's four live video and fascia feeds."""
    from barn import vault_height
    from math import dist
    from mathutils import Vector

    def mesh(name, vertices, faces, material):
        for i, indices in enumerate(faces):
            pts = [vertices[j] for j in indices]
            a, b, c = map(Vector, pts[:3])
            out = tuple((b-a).cross(c-a))
            # Caps and clipped corners stay metal. Each broad flat reads
            # left to right in bowl.py's left-handed court coordinates.
            slot = None
            if material == "Video":
                slot = ("mainEnd" if abs(out[0]) > abs(out[1]) else "mainLong", "main")
            elif i >= 2 and i % 2 == 0:
                slot = {"Lower LED": ("barLong", "bar"),
                        "Upper LED": ("doorWide", "lower"),
                        "Venue name": ("name", "name")}.get(name)
            if slot:
                label, kind = slot
                region(label, dist(pts[0], pts[1]), dist(pts[1], pts[2]), kind)
                uv = [(1, 1), (0, 1), (0, 0), (1, 0)]
                sides.append((face(pts, "screen", out, uvs=uv), label))
            else:
                face(pts, "trim" if material == "Maroon" else "housing", out)

    # Provisional lift from the baseline reference (barn.md).
    bottom = 25
    geometry(bottom, mesh)
    for x in (41, 53):
        for y in (19, 31):
            rod((x, y, bottom+370*DZ), (x, y, vault_height(y)), .055, "cable", 4)


if __name__ == "__main__":
    study = build(0)
    assert len(study.objects) == 16
    for obj in study.objects:
        if obj.name.startswith("Screen"):
            a, b, c, _ = (v.co for v in obj.data.vertices)
            assert abs((b-a).length - WIDTH) < 1e-5
            assert abs((c-b).length - HEIGHT) < 1e-5
            poly = obj.data.polygons[0]
            assert poly.normal.dot(poly.center - type(a)((47, 25, poly.center.z))) > 0
