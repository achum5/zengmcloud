# Renders the trading cards' art, light and foil into public/img/cards.
# Run through build.sh.
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
ROOT = os.path.dirname(os.path.dirname(HERE))

import numpy as np  # noqa: E402

import designs  # noqa: E402
import eras  # noqa: E402
import foils  # noqa: E402
import modern  # noqa: E402
import relief  # noqa: E402

FACES = {**designs.FACES, **modern.FACES, **eras.FACES}
PRINTS = {**designs.PRINTS, **modern.PRINTS, **eras.PRINTS}
TILES = {**designs.TILES, **eras.TILES}

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else sys.argv[1:]
work = argv[0] if argv else "/tmp/cards"
only = argv[1:]
os.makedirs(work, exist_ok=True)
out_dir = os.path.join(ROOT, "public", "img", "cards")

for name, (paint, options) in FACES.items():
	if only and not any(name.startswith(o) for o in only):
		continue
	t = time.time()
	face = paint(relief.Canvas())
	art = face.fixed.max() > 0.01
	passes = relief.render_face(
		face,
		work,
		name.replace("/", "-"),
		studio=options.get("studio"),
		modes=("art", "diffuse", "gloss") if art else ("diffuse", "gloss"),
	)
	if art:
		relief.save(
			relief.art_image(passes["art"]),
			os.path.join(out_dir, name + "-art.webp"),
			quality=86,
		)
	light = relief.light_image(
		passes["diffuse"], passes["gloss"], face, **options.get("light", {})
	)
	relief.save(
		light, os.path.join(out_dir, name + "-light.webp"), quality=80, alpha_quality=100
	)
	if name in PRINTS:
		# (The face with the pattern, and what it is measured against if
		# that is not the face itself.)
		paint_print, paint_plain = (
			PRINTS[name] if isinstance(PRINTS[name], tuple) else (PRINTS[name], None)
		)
		render = lambda painting, tag: relief.render_face(
			painting(relief.Canvas()),
			work,
			name.replace("/", "-") + tag,
			studio=options.get("studio"),
			modes=("diffuse", "gloss"),
		)
		pressed = render(paint_print, "-print")
		plain = render(paint_plain, "-plain") if paint_plain else passes
		keys = ("shade", "shine", "under")
		laid = {k: v for k, v in options.get("light", {}).items() if k in keys}
		laid.update(options.get("print", {}))
		relief.save(
			relief.print_image(pressed, plain, **laid),
			os.path.join(out_dir, name + "-print.webp"),
			quality=80,
			alpha_quality=60,
		)
	print(f"{name}: {time.time() - t:.0f}s", flush=True)

# Tiles: painted to meet themselves at the edges, rendered with a margin of
# themselves around them so the light and shade at the edges are right too.
MARGIN = 10
for name, (paint, size, laid) in TILES.items():
	if only and not any(("tile/" + name).startswith(o) for o in only):
		continue
	t = time.time()
	tile = paint(relief.Canvas(size, size))
	face = relief.Face(relief.Canvas(size + 2 * MARGIN, size + 2 * MARGIN))
	pad = round(MARGIN * tile.c.res)
	for key in ("height", "micro", "rough", "metal", "coat", "aniso", "tone", "color"):
		a = getattr(tile, key)
		wrapped = np.pad(a, ((pad, pad), (pad, pad)) + ((0, 0),) * (a.ndim - 2), mode="wrap")
		setattr(face, key, wrapped)
	passes = relief.render_face(
		face, work, "tile-" + name, modes=("diffuse", "gloss"), studio=dict(panel=lambda x, y: 0.35 + 0 * x)
	)
	light = relief.light_image(
		passes["diffuse"], passes["gloss"], face, even=8 * relief.RES, **laid
	)
	crop = round(MARGIN * relief.RES)
	light = light[crop:-crop, crop:-crop]
	relief.save(light, os.path.join(out_dir, name + ".webp"), quality=80, alpha_quality=60)
	print(f"tile/{name}: {time.time() - t:.0f}s", flush=True)

for name, (paint, light, laid) in foils.FOILS.items():
	if only and not any(("foil/" + name).startswith(o) for o in only):
		continue
	t = time.time()
	face = paint(relief.Canvas())
	laid = dict(laid)
	quality = laid.pop("quality", 60)
	alpha_quality = laid.pop("alpha_quality", 35)
	for side, step in (("l", -1), ("c", 0), ("r", 1)):
		shift = (foils.STEP[0] * step, foils.STEP[1] * step)
		passes = relief.render_face(
			face,
			work,
			f"foil-{name}-{side}",
			samples=24 if relief.DRAFT else 48,
			studio=dict(panel=lambda x, y: light(x, y, shift), key=0.0, ambient=0.05),
			modes=("art",),
		)
		relief.save(
			relief.foil_image(passes["art"], **laid),
			os.path.join(out_dir, "foil", f"{name}-{side}.webp"),
			quality=quality,
			alpha_quality=alpha_quality,
			small=side == "c",
			width=256 if relief.DRAFT else 512,
		)
	print(f"foil/{name}: {time.time() - t:.0f}s", flush=True)
