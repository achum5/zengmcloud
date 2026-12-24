import { svgs, type FaceConfig } from "facesjs";
import { stubbleShave, whiskerColor } from "../../../../common/stubbleShade.ts";
import { beardOf } from "./beard3d.ts";
import { facePartsOf, undrawnOf } from "./faceParts.ts";
import { irisOf } from "./faceReal.ts";
import { faceSvgString } from "./faceSvg.ts";
import { strapsOf, type HeadWorn } from "./headWear.ts";
import { cutBehind, cutOf, grownOf } from "./hairGrown.ts";
import { CARD_FILES } from "./hairCards.ts";
import {
	type HeadLayers,
	type HeadNose,
	type HeadTone,
	MOUTH_PART,
} from "./headGeo.ts";

// HIS FACE'S DRAWINGS FOR HIS HEAD, AND WHAT HIS HEAD IS MADE OF: all of
// it plain strings and numbers, no page needed - so worked out off the
// page, in the heads' worker (see headWorker.ts), where his head is built
// from them; only the drawings made pictures on the page (see faces.ts).

// Nobody plays in a cap (or a Santa hat): off it comes. Headbands and eye
// black stay - they belong on a court.
export const CAPS = new Set(["hat", "hat2", "hat3", "santa-hat"]);

export const overridesOf = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn: boolean,
) => {
	const shave = stubbleShave(face.head?.shave, whiskerColor(face));
	const overrides: Record<string, unknown> = {};
	if (colors) {
		overrides.teamColors = colors;
	}
	if (!capOn && CAPS.has(face.accessories?.id)) {
		overrides.accessories = { id: "none" };
	}
	if (shave !== undefined) {
		overrides.head = { shave };
	}
	return overrides;
};

// WHETHER ANYTHING DRAWN ON HIS HEAD IS IN HIS TEAM'S COLORS: a headband, some
// glasses, a few beards. (Not his shoulders or his jersey: the body draws its
// own.)
export const teamColored = (face: FaceConfig): boolean =>
	Object.entries(face).some(([name, part]) => {
		if (name === "body" || name === "jersey") {
			return false;
		}
		const drawing = (
			svgs as unknown as Record<string, Record<string, string> | undefined>
		)[name]?.[(part as { id?: string } | undefined)?.id ?? ""];
		return !!drawing && /\$\[(?:primary|secondary|accent)]/.test(drawing);
	});

// faces.js's drawing of a face, as it writes it (an SVG, 400 x 600): just
// his head - no shoulders or jersey, no neck, the body draws its own.
// (Written here, not laid out in the page - see faceSvg.ts.)
export const faceSvg = (face: FaceConfig, overrides: Record<string, unknown>) =>
	faceSvgString(face, {
		...overrides,
		body: { id: "none" },
		jersey: { id: "none" },
	})
		.replace('width="100%"', 'width="400"')
		.replace('height="100%"', 'height="600"');

export const NONE = { id: "none" };

// HIS FACE'S DRAWING IN LAYERS, for his head with depth (see headGeo.ts):
// all of him as drawn (the line round his head left out - at its edge his
// head turns away, a shape with no line round it), his head alone, his
// ears, his hair in front of his head, his hair behind it, and what he
// wears round his head - side by side in one picture.
const DEEP = { scale: 0.6, w: 400, h: 600 };
const NO_FEATURES = {
	eye: NONE,
	eyebrow: NONE,
	eyeLine: NONE,
	smileLine: NONE,
	miscLine: NONE,
	facialHair: NONE,
	mouth: NONE,
	nose: NONE,
	glasses: NONE,
	accessories: NONE,
};
const BANDS = new Set(["headband", "headband-high"]);
const TILES = 13;

// HOW HIS FACE IS DRAWN FOR HIS HEAD WITH DEPTH: not in lines. His nose,
// his eyes and his brows are left off (his head's own - see headGeo.ts
// noseAt, paintEyes, paintBrows: each eye as drawn, its opening and where
// he looks, in a picture of its own - see EYE_OPEN - and his brows the
// same), and the lines on
// his face (under his eyes, by his mouth, across his brow: creases in his
// head instead - see HeadLayers `lines`); the line round his ears, his
// head, his brows and his hair goes (the lines on his hair: shade in it
// instead - see HeadLayers `hairLine`); round his beard it is all but gone;
// his eyes and lips are drawn in their own colors, not black. (Each a
// copy of faces.js's own drawing of it, under an id of its own - see
// lookOf.)
const LOOK_3D = "~3d";
const paint = (s: string, how: "stroke" | "fill", from: string, to: string) =>
	s.replace(
		new RegExp(String.raw`${how}(:|=")#${from}\b`, "gi"),
		`${how}$1${to}`,
	);
const WHITES = ["fff", "ffffff", "f5f3ee"];
const unlined = (s: string) => `<g stroke-opacity="0">${s}</g>`;
const LOOK_OF: Record<string, (s: string, id: string) => string> = {
	ear: unlined,
	head: unlined,
	hair: unlined,
	hairBg: unlined,
	accessories: (s) => `<g stroke-opacity=".4">${s}</g>`,
	// (Blush as a flush of color, not hatched; freckles as spots.)
	miscLine: (s, id) =>
		id === "blush"
			? s.replace(/<path[^>]*\/>/, "")
			: id === "freckles2"
				? (svgs.miscLine as Record<string, string>).freckles1!
				: s,
};
// (Which of the lines on his face stay in his face's picture: the color of
// it, not lines.)
const MISC_KEPT = new Set(["blush", "freckles1", "freckles2"]);
// HIS SKIN'S OWN COLOR where faces.js draws blush or freckles, on a head
// built round his drawing (see faceParts.ts UNDRAWN - the lines on his face
// his skin's relief): a flush in his cheeks, soft-edged, not a disc with
// strokes over it; freckles scattered as they come, each its own size and
// shade, where faces.js puts its dots or strokes (each side the other's
// mirror, as drawn) - the same on him every time.
const SKIN_LOOK = "~skin";
const FRECKLES: Record<
	string,
	{ x: number; y: number; rx: number; ry: number; n: number; a: number }
> = {
	freckles1: { x: 129, y: 371, rx: 33, ry: 27, n: 34, a: 0.5 },
	freckles2: { x: 128, y: 372, rx: 30, ry: 16, n: 26, a: 0.42 },
};
const skinLook = (s: string, id: string) => {
	if (id === "blush") {
		const discs = s.match(/<ellipse[^>]*\/>/g) ?? [];
		return `<defs><filter id="skin-flush" x="-50%" y="-50%" width="200%" height="200%"><feGaussianBlur stdDeviation="9"/></filter></defs><g filter="url(#skin-flush)">${discs
			.map((e) =>
				e
					.replace(
						/rx="([\d.]+)"/,
						(_, r: string) => `rx="${Number(r) * 1.15}"`,
					)
					.replace(
						/ry="([\d.]+)"/,
						(_, r: string) => `ry="${Number(r) * 1.15}"`,
					),
			)
			.join("")}</g>`;
	}
	const f = FRECKLES[id];
	if (!f) {
		return s;
	}
	let seed = 9301;
	const rnd = () => {
		seed = (seed * 16807) % 2147483647;
		return seed / 2147483647;
	};
	const spots: string[] = [];
	for (let i = 0; i < f.n; i++) {
		// (Thicker toward his nose and up under his eye.)
		const t = Math.sqrt(rnd());
		const a = rnd() * Math.PI * 2;
		const dx = Math.cos(a) * t * f.rx;
		const dy = Math.sin(a) * t * f.ry;
		const x = f.x + dx + (dx > 0 ? -0.15 : 0.1) * Math.abs(dx);
		const y = f.y + dy - 0.12 * Math.abs(dy);
		const r = 0.7 + 1.1 * rnd() ** 2;
		const o = f.a * (0.45 + 0.55 * rnd());
		const rx = r * (0.85 + 0.3 * rnd());
		for (const X of [x, 400 - x]) {
			spots.push(
				`<ellipse cx="${X.toFixed(1)}" cy="${y.toFixed(1)}" rx="${rx.toFixed(2)}" ry="${r.toFixed(2)}" opacity="${o.toFixed(2)}"/>`,
			);
		}
	}
	return `<defs><filter id="skin-freckle"><feGaussianBlur stdDeviation="0.45"/></filter></defs><g fill="#7a4a24" style="mix-blend-mode:multiply" filter="url(#skin-freckle)">${spots.join("")}</g>`;
};
const lookId = (
	name: string,
	id: string,
	how = LOOK_OF[name],
	look = LOOK_3D,
) => {
	const all = (svgs as unknown as Record<string, Record<string, string>>)[name];
	const own = all?.[id];
	if (!all || !how || own === undefined || own === "") {
		return id;
	}
	all[id + look] ??= how(own, id);
	return id + look;
};
// (His eye as drawn, for its opening and where he looks: no line round it,
// its white white and its pupil black - see headGeo.ts HeadLayers `eyes`.)
const EYE_OPEN = "~open";
// (His brows as drawn, by themselves, in their own color.)
const BROWS = "~brows";
// (His hair's lines as drawn, by themselves: its lines only, not what they
// fill - see headGeo.ts HeadLayers `hairLine`.)
const LINES = "~line";
const linesOnly = (s: string) => `<g fill-opacity="0">${s}</g>`;
// (His beard and his mustache as drawn, by themselves: their lines his
// hair's color too - a thin mustache is only a line.)
const BEARD = "~own";
// (Cornrows grown as braids of their own - see hairCards.ts: where they
// grow all of it, not the drawing's rows with his scalp between - each
// row's bar as wide as to the next, its outline in its own color.)
const ROWS_WHOLE = "~whole";
const rowsWhole = (s: string) =>
	s.replaceAll(
		/stroke="#000"(?: stroke-linejoin="round")? stroke-width="[34]"/g,
		'stroke="$[hairColor]" stroke-width="12" stroke-linejoin="round"',
	);
const beardOwn = (s: string) =>
	s.replaceAll(
		/stroke(:|=")#000\b/gi,
		(_, by: string) => `stroke${by}$[hairColor]`,
	);
// (His mouth as drawn, by itself, each part of it its own color - see
// headGeo.ts MOUTH_PART: his lips, his teeth, the inside of his mouth,
// the lines of it - all of them solid.)
const MOUTH_PARTS = "~parts";
const mouthParts = (s: string) => {
	let t = s.replaceAll(
		"opacity:.05;mix-blend-mode:multiply;fill:#501414",
		"fill:#ff0000",
	);
	for (const w of WHITES) {
		t = paint(t, "fill", w, "#ffffff");
	}
	t = paint(t, "fill", "000", "#0000ff");
	t = paint(t, "stroke", "000", "#00ff00");
	// (A line drawn filled, in faces.js's default black.)
	return t.replaceAll(/<path(?![^>]*fill)/g, '<path fill="#00ff00"');
};
// (An eye drawn with no white to it, its iris under a lid line: the white
// of it, under that lid, behind its iris.)
const EYE_WHITE_UNDER: Record<string, string> = {
	female9:
		'<path d="M166 379C176 368 190 365 199 365S222 371 226 379.5C220 390 209 396 198 396S172 389 166 379Z" fill="#fff"/>',
};
const eyeOpen = (s: string, id: string) => {
	let t = (EYE_WHITE_UNDER[id] ?? "") + s;
	for (const w of WHITES) {
		t = paint(t, "fill", w, "#ffffff");
	}
	// (As big as drawn: the line round it his eye open out to its edge, and
	// his pupil as big as drawn, its line and all - none of the rest of the
	// lines drawn on it: not his lashes, each a line or a few, white-filled
	// as they are.)
	t = t
		.replace(
			/(<path d="([^"]*)" )style="([^"]*fill:#ffffff;[^"]*stroke:#000[^"]*)"/gi,
			(all, start: string, d: string, st: string) =>
				(d.match(/m/gi)?.length ?? 0) > 1 ||
				(d.match(/-?\d*\.?\d+/g)?.length ?? 0) <= 8
					? all
					: `${start}style="${st};stroke:#ffffff;stroke-opacity:1"`,
		)
		.replace(
			/style="([^"]*fill:#000;[^"]*stroke:#000[^"]*)"/gi,
			(_, st: string) => `style="${st};stroke-opacity:1"`,
		);
	return unlined(t);
};
// HOW HIS FACE IS DRAWN FLAT (see faces.ts faceSprite), till his head with
// depth is in: as faces.js draws it, but no line round his head, his ears or
// his hair - none round the rest of him, nor round his head with depth.
const NO_LINE = ["head", "ear", "hair", "hairBg"] as const;
export const noLineOf = (
	face: FaceConfig,
	base: Record<string, unknown>,
	capOn: boolean,
) => {
	const o = { ...base };
	for (const name of NO_LINE) {
		const id = face[name]?.id ?? "none";
		// (Under a cap, faces.js cuts his hair to fit by its id: his own.)
		if (
			id !== "none" &&
			!(name === "hair" && capOn && CAPS.has(face.accessories?.id))
		) {
			o[name] = { ...(base[name] as object | undefined), id: lookId(name, id) };
		}
	}
	return o;
};
const lookOf = (
	face: FaceConfig,
	base: Record<string, unknown>,
	capOn: boolean,
) => {
	const o: Record<string, unknown> = {
		...base,
		nose: NONE,
		eye: NONE,
		eyebrow: NONE,
		mouth: NONE,
		facialHair: NONE,
		eyeLine: NONE,
		smileLine: NONE,
	};
	// (Under a cap, faces.js cuts his hair to fit by its id: his own.)
	const capped = capOn && CAPS.has(face.accessories?.id);
	for (const name of Object.keys(LOOK_OF)) {
		const mine = base[name] as { id?: string } | undefined;
		const id = mine?.id ?? (face as Record<string, any>)[name]?.id;
		if (typeof id !== "string" || id === "none") {
			continue;
		}
		if (name === "miscLine" && !MISC_KEPT.has(id)) {
			o.miscLine = NONE;
			continue;
		}
		if (
			(name === "hair" && capped) ||
			(name === "accessories" && !BANDS.has(id))
		) {
			continue;
		}
		o[name] = { ...mine, id: lookId(name, id) };
	}
	return o;
};
// (The drawings of him, each a picture of its own (or none: nothing of
// him to draw in it) - made pictures on the page, a few at a time between
// its frames: see faces.ts.)
// HIS STUBBLE SOFT AT ITS EDGES, as stubble is: faces.js draws its shadow
// (his beard's, his scalp's - see stubbleShade.ts) flat, cut hard round
// it, and on a head in the round that edge, up his cheek from the corner of
// his mouth to his ear, was a line across his face (Alex, 2026-12-16). So
// in his head's picture it is grown out past its edges so far and blurred
// so much (faces.js units): as dark as drawn up to his outline, fading out
// up his cheek - none of it off his head (cut to his outline).
const STUBBLE_SOFT = { grow: 10, blur: 6 } as const;
const softStubble = (
	svg: string,
	shave: string | undefined,
	outline: string | undefined,
) => {
	if (!shave || !outline) {
		return svg;
	}
	const fill = `fill="${shave}"`;
	if (!svg.includes(fill)) {
		return svg;
	}
	const S = STUBBLE_SOFT;
	const defs =
		`<defs><clipPath id="stubbleIn"><path d="${outline}"/></clipPath>` +
		`<filter id="stubbleSoft" filterUnits="userSpaceOnUse" x="-100" y="-100" width="600" height="800">` +
		`<feMorphology operator="dilate" radius="${S.grow}"/>` +
		`<feGaussianBlur stdDeviation="${S.blur}"/></filter></defs>`;
	return svg
		.replace(/<svg[^>]*>/, (open) => open + defs)
		.replaceAll(
			fill,
			`${fill} filter="url(#stubbleSoft)" clip-path="url(#stubbleIn)"`,
		);
};
// (But none of it on a drawn head: grown where his beard and his hair are,
// all round him - see stubble.ts.)
const SHORN = "~shorn";
const shorn = (s: string) =>
	s.replaceAll(/<path[^>]*\$\[(?:face|head)Shave][^>]*>/g, "");
const layersSvg = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn: boolean,
	// (Parts of his had in 3D, not drawn - see faceParts.ts.)
	undrawn: ReadonlySet<string>,
	// (A drawn head - see gpu/setting.ts HEADS.)
	drawn: boolean,
	// (His hair grown out of his head, not drawn on it.)
	grown: boolean,
): string[] => {
	const base = overridesOf(face, colors, capOn);
	if (drawn && face.head) {
		base.head = {
			...(base.head as object | undefined),
			id: lookId("head", face.head.id, shorn, SHORN),
		};
	}
	// (Only so much of him: his head, or some more things of his and no
	// head.)
	type Kept =
		| "ear"
		| "hair"
		| "hairBg"
		| "accessories"
		| "eyeLine"
		| "smileLine"
		| "miscLine";
	const only = (...asked: Kept[]) => {
		const o: Record<string, unknown> = {
			...base,
			...NO_FEATURES,
			ear: NONE,
			hair: NONE,
			hairBg: NONE,
		};
		if (asked.length > 0) {
			const keep = asked.filter(
				(k) =>
					(face[k]?.id ?? "none") !== "none" &&
					(k !== "miscLine" || !MISC_KEPT.has(face[k].id)),
			);
			// (Nothing of them on him: nothing to draw.)
			if (keep.length === 0) {
				return "";
			}
			for (const k of keep) {
				if (k in base) {
					o[k] = base[k];
				} else {
					delete o[k];
				}
			}
			o.head = { ...(base.head as object), id: "none" };
		}
		return faceSvg(face, o);
	};
	const head = only();
	// (The lines on his hair as drawn, or on the hair behind his head, by
	// themselves - not his hair cut to fit under a cap.)
	const hairLines = (k: "hair" | "hairBg") =>
		(face[k]?.id ?? "none") === "none" ||
		(k === "hair" && capOn && CAPS.has(face.accessories?.id))
			? ""
			: faceSvg(face, {
					...base,
					...NO_FEATURES,
					ear: NONE,
					hair: NONE,
					hairBg: NONE,
					head: { ...(base.head as object), id: "none" },
					[k]: { ...face[k], id: lookId(k, face[k].id, linesOnly, LINES) },
				});
	let whole = faceSvg(
		face,
		drawn
			? {
					...base,
					...(MISC_KEPT.has(face.miscLine?.id) && {
						miscLine: {
							...face.miscLine,
							id: lookId("miscLine", face.miscLine.id, skinLook, SKIN_LOOK),
						},
					}),
					...Object.fromEntries([...undrawn].map((k) => [k, NONE])),
				}
			: lookOf(face, base, capOn),
	);
	const line = /<path[^>]*>/.exec(head)?.[0];
	if (line) {
		whole = whole.replace(
			line,
			line.replace(/stroke-width="[^"]*"/, 'stroke-width="0"'),
		);
		whole = softStubble(
			whole,
			(base.head as { shave?: string } | undefined)?.shave ?? face.head?.shave,
			/\sd="([^"]*)"/.exec(line)?.[1],
		);
	}
	// (Just him, without the rest of him: what is asked for, by itself.)
	const alone = (name: string, look: Record<string, unknown>) =>
		faceSvg(face, {
			...base,
			...NO_FEATURES,
			ear: NONE,
			hair: NONE,
			hairBg: NONE,
			head: { ...(base.head as object), id: "none" },
			[name]: look,
		});
	const none = (name: keyof FaceConfig) =>
		((face[name] as { id?: string } | undefined)?.id ?? "none") === "none";
	return [
		whole,
		head,
		only("ear"),
		only("hair"),
		only("hairBg"),
		BANDS.has(face.accessories?.id) ? only("accessories") : "",
		// (A drawn head's: his skin's relief - see faceParts.ts.)
		drawn ? "" : only("eyeLine", "smileLine", "miscLine"),
		none("eye")
			? ""
			: alone("eye", { id: lookId("eye", face.eye.id, eyeOpen, EYE_OPEN) }),
		none("eyebrow")
			? ""
			: alone("eyebrow", {
					...(base.eyebrow as object | undefined),
					id: lookId("eyebrow", face.eyebrow.id, unlined, BROWS),
				}),
		none("mouth")
			? ""
			: alone("mouth", {
					...(base.mouth as object | undefined),
					id: lookId("mouth", face.mouth.id, mouthParts, MOUTH_PARTS),
				}),
		none("facialHair")
			? ""
			: alone("facialHair", {
					...(base.facialHair as object | undefined),
					id: lookId("facialHair", face.facialHair.id, beardOwn, BEARD),
				}),
		hairLines("hair"),
		grown ? "" : hairLines("hairBg"),
	];
};
// (Which part of his mouth a pixel of its picture is - see mouthParts:
// the nearest of their colors, so a pixel blended between two of them at
// their edge is still one of them, no gap between them.)
const PART_COLORS = [
	[MOUTH_PART.line, 0, 255, 0],
	[MOUTH_PART.inside, 0, 0, 255],
	[MOUTH_PART.teeth, 255, 255, 255],
	[MOUTH_PART.lips, 255, 0, 0],
] as const;
const partOf = (all: Uint8ClampedArray, o: number) => {
	let best = 0;
	let near = 200 ** 2;
	for (const [part, r, g, b] of PART_COLORS) {
		const d =
			(all[o]! - r) ** 2 + (all[o + 1]! - g) ** 2 + (all[o + 2]! - b) ** 2;
		if (d < near) {
			near = d;
			best = part;
		}
	}
	return best;
};
// Each drawing's picture: its size (px), so many of them to a faces.js unit
// - half as fine for a head made small (see HeadAsk `small`).
const tileAt = (scale: number) => ({
	scale,
	w: Math.round(DEEP.w * scale),
	h: Math.round(DEEP.h * scale),
});
export const TILE = tileAt(DEEP.scale);
export const SMALL_TILE = tileAt(DEEP.scale / 2);
// (Of a head only ever cast - see headGeo.ts HeadTone `castOnly`: a cast's
// picture is half as fine again over his face.)
export const CAST_TILE = tileAt(DEEP.scale / 4);
export const tileFor = ({
	small,
	castOnly,
}: {
	small?: boolean;
	castOnly?: boolean;
}) => (castOnly ? CAST_TILE : small ? SMALL_TILE : TILE);
// (A drawing at its picture's size.)
export const tileSized = (svg: string, tile: typeof TILE) =>
	svg
		.replace('width="400"', `width="${tile.w}"`)
		.replace('height="600"', `height="${tile.h}"`);
// ALL OF A SMALL HEAD'S DRAWINGS ON ONE SHEET, side by side: one drawing for
// the page to load and one picture to read back, a third of the work of a
// dozen of each - and one turn between the game's frames in place of a
// dozen (see faces.ts). As each is alone: what it names its own (its
// filters, its clips), what it blends with nothing but itself.
export const tileSheet = (svgs: readonly string[], tile: typeof TILE) => {
	const cells = svgs.map((svg, i) =>
		tileSized(svg, tile)
			.replaceAll(/\bid="([^"]+)"/g, `id="t${i}-$1"`)
			.replaceAll(/url\(#([^)]+)\)/g, `url(#t${i}-$1)`)
			.replaceAll(/href="#([^"]+)"/g, `href="#t${i}-$1"`)
			.replace("<svg", `<svg x="${i * tile.w}"`),
	);
	return {
		svg: `<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="${svgs.length * tile.w}" height="${tile.h}">${cells.map((cell) => `<g style="isolation:isolate">${cell}</g>`).join("")}</svg>`,
		w: svgs.length * tile.w,
		h: tile.h,
	};
};
// (And its pixels - RGBA - each drawing's its own again.)
export const sheetTiles = (
	all: Uint8ClampedArray,
	n: number,
	tile: typeof TILE,
) => {
	const row = tile.w * 4;
	return Array.from({ length: n }, (_, i) => {
		const px = new Uint8ClampedArray(row * tile.h);
		for (let y = 0; y < tile.h; y++) {
			const from = (y * n + i) * row;
			px.set(all.subarray(from, from + row), y * row);
		}
		return px;
	});
};
// (And from their pixels, each apart - RGBA, TILE in size; none for a
// drawing with nothing in it.)
export const layersFrom = (
	tiles: readonly (Uint8ClampedArray | undefined)[],
	tile = TILE,
): HeadLayers => {
	const { w, h, scale } = tile;
	const n = w * h;
	const pic = tiles[0] ?? new Uint8ClampedArray(n * 4);
	const masks = Array.from({ length: TILES - 1 }, () => new Uint8Array(n));
	// (And in his mouth's picture, which part of it each pixel is; his
	// beard's, its colors.)
	const mouth = new Uint8Array(n);
	const beard = tiles[10] ?? new Uint8ClampedArray(n * 4);
	// (And in his brows' picture, their color: the mean of it where solid.)
	const brow = [0, 0, 0, 0];
	// (And in his eyes' picture, where it is dark: his pupils.)
	const pupils = new Uint8Array(n);
	for (let k = 0; k < masks.length; k++) {
		const all = tiles[k + 1];
		if (!all) {
			continue;
		}
		const m = masks[k]!;
		for (let i = 0; i < n; i++) {
			const a = all[i * 4 + 3]!;
			m[i] = a;
			if (k === 8) {
				mouth[i] = a >= 128 ? partOf(all, i * 4) : 0;
			} else if (k === 7) {
				if (a >= 250) {
					brow[0]! += all[i * 4]!;
					brow[1]! += all[i * 4 + 1]!;
					brow[2]! += all[i * 4 + 2]!;
					brow[3]!++;
				}
			} else if (k === 6) {
				pupils[i] = a >= 128 && all[i * 4]! < 100 ? a : 0;
			}
		}
	}
	return {
		w,
		h,
		x0: 0,
		y0: 0,
		scale,
		pic,
		head: masks[0]!,
		ear: masks[1]!,
		hair: masks[2]!,
		hairBg: masks[3]!,
		band: masks[4]!,
		lines: masks[5]!,
		eyes: masks[6]!,
		pupils,
		brows: masks[7]!,
		mouth,
		facialHair: masks[9]!,
		beard,
		hairLine: masks[10]!,
		hairBgLine: masks[11]!,
		...(brow[3]! > 0 && {
			browColor: [0, 1, 2].map((i) => brow[i]! / brow[3]!) as [
				number,
				number,
				number,
			],
		}),
	};
};
const bytes = (hex: string | undefined, or: string) => {
	const h = hex && /^#[\da-f]{6}$/i.test(hex) ? hex : or;
	return [1, 3, 5].map((i) => Number.parseInt(h.slice(i, i + 2), 16)) as [
		number,
		number,
		number,
	];
};
// HIS NOSE, for his head with depth (see headGeo.ts HeadNose): each of
// faces.js's noses as wide and as tall as it is drawn at its own size
// (faces.js units, its outline's line apart - a nose drawn from the side
// as wide as an average one), drawn about the middle of it at (200, 370),
// so much bigger or smaller as his face has it; and the shape of it as
// drawn - how far out it stands, how round its tip, how flared its wings,
// how wide its bridge, a hump down it, its tip turned up.
type NoseShape = readonly [
	w: number,
	h: number,
	out: number,
	tip: number,
	flare: number,
	bridge: number,
	hump: number,
	up: number,
];
const SIDE_WIDE = 44;
const NOSES: Record<string, NoseShape> = {
	honker: [32, 55, 1.3, 13, 0.8, 9, 0.15, 0],
	nose1: [60, 12, 0.8, 10, 1.3, 7, 0, 0.1],
	nose2: [SIDE_WIDE, 65, 1.15, 9, 0.9, 7, 0, 0.05],
	nose3: [50, 20, 1, 7, 0.8, 7, 0.1, -0.1],
	nose4: [SIDE_WIDE, 50, 1.1, 6, 0.7, 6, 0.2, -0.15],
	nose5: [70, 25, 0.85, 10, 1.45, 8, 0, 0.1],
	nose6: [61, 75, 1.15, 12, 1.2, 11, 0.05, 0],
	nose7: [40, 45, 1, 9, 1, 7, 0, 0],
	nose8: [29, 33, 0.85, 9, 0.9, 6, 0, 0.1],
	nose9: [SIDE_WIDE, 43, 1.05, 7, 0.8, 6, 0.25, -0.1],
	nose10: [31, 10, 0.7, 8, 0.8, 6, 0, 0.35],
	nose11: [55, 30, 0.95, 11, 1.2, 8, 0, 0],
	nose12: [63, 95, 1.25, 13, 1.25, 9, 0.1, 0],
	nose13: [SIDE_WIDE, 65, 1.2, 11, 1, 8, 0.45, 0],
	nose14: [23, 15, 0.65, 7, 0.7, 6, 0, 0.3],
	pinocchio: [SIDE_WIDE, 38, 1.6, 6, 0.6, 5, 0, 0.2],
	small: [48, 19, 0.7, 8, 0.9, 6, 0, 0.25],
};
export const noseOf = (face: FaceConfig): HeadNose | undefined => {
	const shape = NOSES[face.nose?.id ?? ""];
	const size = face.nose?.size;
	if (!shape || typeof size !== "number") {
		return undefined;
	}
	const [w, h, out, tip, flare, bridge, hump, up] = shape;
	const { y = 0, width = 1, height = 1 } = face.nose;
	return {
		foot: 370 + y + (h * size * height) / 2,
		wide: w * size * width,
		big: profileOf(face).nose ?? 1,
		out,
		tip,
		flare,
		bridge,
		hump,
		up,
	};
};

// (How dark the stubble on his face is, as faces.js has it: see headGeo.ts
// HeadTone `stubble`.)
const stubbleDark = (face: FaceConfig) => {
	const much = /,\s*([\d.]+)\s*\)$/.exec(face.head?.shave ?? "")?.[1];
	return much ? Math.min(1, Number(much)) || 0 : 0;
};
// HIS BEARD AS REAL HAIR (see beard3d.ts): which of faces.js's it is, its
// color (his hair's, as faces.js colors it), and curled tight - his hair
// is, or, short or shaved, his skin is dark: the tight curl most such men's
// beards grow in.
const COILED =
	/^(afro|afro2|cornrows|curly|curly2|curly3|curlyFade1|curlyFade2|dreads|high|juice|blowoutFade|waves|mini-afro|frohawk|twists-fade|locs-.*|braids-long|cornrows-.*)$/;
// (Long cuts grown as hair cards hanging down - see hairCards.ts
// CARD_FILES `hang` - or, till they are, drawn as ever.)
const longGrown = (id: string | undefined) => !!id && !!CARD_FILES[id]?.hang;

const grownBeard = (face: FaceConfig) => {
	const id = face.facialHair?.id;
	if (!beardOf(id)) {
		return;
	}
	const skin = bytes(face.body?.color, DEFAULT_SKIN);
	const dark = (skin[0] * 0.3 + skin[1] * 0.59 + skin[2] * 0.11) / 255 < 0.42;
	const hairId = face.hair?.id ?? "";
	const plain =
		/^(bald|short|short2|short3|short-bald|crop|crop-fade|crop-fade2|short-fade|short-fade-2|tall-fade|fauxhawk-fade|hair|lineup|receding)$/.test(
			hairId,
		);
	return {
		id: id!,
		coil: COILED.test(hairId) || (plain && dark),
		color: bytes(whiskerColor(face), DEFAULT_HAIR),
		...(face.facialHair.length && { longer: face.facialHair.length }),
	};
};

// How his hair sits on the back of his head, for drawing it from the side
// and from behind: none; cropped close to his skull (or standing up off the
// top of it - see HairStyle); full round his head, over his ears (an afro,
// a shag); or hanging down past his neck (long hair).
export type HairCut = "bald" | "short" | "big" | "long";
const BIG_HAIR = /^(afro$|shaggy|emo$|locs-short$)/;
// (Not female11: swept up, cut short to his ears.)
const LONG_HAIR =
	/^(longHair|locs-long|braids-long|long-curls|mullet|female(?!(8|11)$))/;
export const hairCut = (id: string | undefined): HairCut =>
	!id || id === "bald"
		? "bald"
		: LONG_HAIR.test(id)
			? "long"
			: BIG_HAIR.test(id)
				? "big"
				: "short";

// The shape of his hair beyond that, as his face has it, for the side and
// the back of his head to match: how high it stands off his skull (head
// radii), and its top - smooth, curly, spiky, or cut flat (a high top). And
// whether it is faded at the sides and back, or thin all over (a buzz);
// in rows back over his skull (cornrows); a strip down the middle, the sides
// faded (a faux-hawk); bald on top, round the sides only; or gathered up in
// a bun (locs, tied up).
export type HairStyle = {
	height: number;
	top: "smooth" | "curly" | "spiky" | "flat";
	fade?: boolean;
	thin?: boolean;
	rows?: boolean;
	strip?: boolean;
	crown?: boolean;
	bun?: boolean;
};
const STYLES: [RegExp, HairStyle][] = [
	[/^afro$/, { height: 0.42, top: "curly" }],
	[/^afro2$/, { height: 0.3, top: "spiky" }],
	[/^blowoutFade$/, { height: 0.28, top: "spiky", fade: true }],
	[/^cornrows/, { height: 0.04, top: "smooth", rows: true, fade: true }],
	[/^crop-fade/, { height: 0.08, top: "smooth", fade: true }],
	[/^curlyFade/, { height: 0.2, top: "curly", fade: true }],
	[/^(twists-fade|curly-fringe)$/, { height: 0.28, top: "curly", fade: true }],
	[/^curly/, { height: 0.26, top: "curly" }],
	[/^dreads$/, { height: 0.12, top: "curly", bun: true, fade: true }],
	[/^faux-hawk$/, { height: 0.34, top: "spiky", strip: true }],
	[/^fauxhawk-fade$/, { height: 0.34, top: "spiky", strip: true, fade: true }],
	[/^female8$/, { height: 0.1, top: "smooth", bun: true }],
	[/^(high|juice)$/, { height: 0.58, top: "flat" }],
	[/^tall-fade$/, { height: 0.46, top: "flat", fade: true }],
	[/^(messy|spike)/, { height: 0.24, top: "spiky" }],
	[/^shaggy/, { height: 0.2, top: "spiky" }],
	[/^short-bald$/, { height: 0.04, top: "smooth", crown: true }],
	[/^waves$/, { height: 0.06, top: "smooth", fade: true }],
	[/^mini-afro$/, { height: 0.24, top: "curly", fade: true }],
	[/^frohawk$/, { height: 0.4, top: "curly", strip: true, fade: true }],
	[/^locs-fade$/, { height: 0.14, top: "curly", fade: true }],
	[/^(quiff|comb-over)$/, { height: 0.2, top: "smooth", fade: true }],
	[/^man-bun$/, { height: 0.1, top: "smooth", bun: true }],
	[/^short-fade/, { height: 0.02, top: "smooth", thin: true }],
];
const CROPPED: HairStyle = { height: 0.08, top: "smooth" };
export const hairStyle = (id: string | undefined): HairStyle =>
	STYLES.find(([re]) => re.test(id ?? ""))?.[1] ?? CROPPED;

// What of his face still shows side on, where the face itself does not: a
// beard - along his jaw, on his chin, over his lip, or sideburns - a
// headband (low on his brow, or high), eye black.
export type Profile = {
	jaw?: boolean;
	chin?: boolean;
	lip?: boolean;
	burns?: boolean;
	band?: { high: boolean; color: string; stripe: string };
	eyeBlack?: boolean;
	// How big his nose and his ears are (1 about average), and how full his
	// face (0 lean to 1).
	nose?: number;
	ear?: number;
	full?: number;
};

export const profileOf = (
	face: FaceConfig | undefined,
	colors?: [string, string, string],
): Profile => {
	const out: Profile = {};
	const beard = face?.facialHair?.id ?? "none";
	if (beard !== "none") {
		const stache =
			/stache|^mustache|^beard|^fullgoatee|^anchor|^goatee-long/i.test(beard);
		out.lip = stache;
		out.jaw = /^(beard|neckbeard|honest-abe|chin-strap|logan|mutton)/.test(
			beard,
		);
		out.chin =
			/^(beard|fullgoatee|goatee|soul|anchor|neckbeard|honest-abe|chin-strap)/.test(
				beard,
			) || /goatee|soul/i.test(beard);
		out.burns =
			out.jaw || /^(sideburns|wilt|harl|mutton|logan)|SB\d/.test(beard);
	}
	const acc = face?.accessories?.id ?? "none";
	if (acc === "headband" || acc === "headband-high") {
		out.band = {
			high: acc === "headband-high",
			color: colors?.[0] ?? "#ffffff",
			stripe: colors?.[1] ?? "#ffffff",
		};
	}
	if (acc === "eye-black") {
		out.eyeBlack = true;
	}
	const nose = face?.nose;
	if (nose && typeof nose.size === "number") {
		out.nose =
			(0.6 + 0.5 * nose.size) *
			(nose.id === "honker" || nose.id === "pinocchio" ? 1.25 : 1);
	}
	if (face?.ear && typeof face.ear.size === "number") {
		out.ear = face.ear.size;
	}
	if (typeof face?.fatness === "number") {
		out.full = face.fatness;
	}
	return out;
};

const DEFAULT_SKIN = "#b07a52";
const DEFAULT_HAIR = "#1f1612";

// Skin and hair for drawing the rest of him, straight from the face config;
// the sprite itself arrives later.
export const headColors = (
	face: FaceConfig | undefined,
): { skin: string; hair: string; cut: HairCut; style: HairStyle } => {
	const skin = face?.body?.color || DEFAULT_SKIN;
	const cut = face ? hairCut(face.hair?.id) : "short";
	return {
		skin,
		hair: cut === "bald" ? skin : face?.hair?.color || DEFAULT_HAIR,
		cut,
		style: hairStyle(face?.hair?.id),
	};
};

// WHAT HE WEARS ON HIS HEAD, as his face has it: a headband in his team's
// first color, all of it as today's are; glasses - goggles on a strap, on a
// player (`worn`: see courtFace.ts); a mask, clear or black.
export type OnFace = "goggles" | "clear" | "black";
export const onFaceOf = (face: FaceConfig): OnFace | undefined =>
	(face.glasses as { worn?: OnFace } | undefined)?.worn;
export const wornOnHead = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
): HeadWorn | undefined => {
	const acc = face.accessories?.id;
	const id = face.glasses?.id ?? "none";
	const how = onFaceOf(face);
	const worn: HeadWorn = {
		...(BANDS.has(acc) && {
			band: {
				high: acc === "headband-high",
				color: bytes(colors?.[0], face.teamColors?.[0] ?? "#ffffff"),
			},
		}),
		...(id === "facemask"
			? { mask: { clear: how !== "black" } }
			: id !== "none" && {
					eyes: {
						kind:
							how === "goggles"
								? "goggles"
								: id.startsWith("glasses2")
									? "half"
									: "full",
						frame: id.endsWith("secondary") ? [196, 199, 204] : [28, 28, 31],
					},
				}),
	};
	return worn.band || worn.eyes || worn.mask ? worn : undefined;
};

// HIS HEAD WITH DEPTH, ASKED FOR: his face and his team's colors; a cap on
// (as worn - see cap.ts); his hair drawn elsewhere, his head bald (see
// faces.ts headHair); his hair real hair grown out of his head (see
// hairGrown.ts) if it can be - not under a cap; a drawn head, or (no longer
// made) a sculpted one - see gpu/setting.ts HEADS, headSculpt.ts.
export type HeadAsk = {
	face: FaceConfig;
	colors: [string, string, string] | undefined;
	capOn: boolean;
	bare: boolean;
	grow: boolean;
	// (His beard real hair - see beard3d.ts - if it can be, or drawn.)
	beards: boolean;
	drawn: boolean;
	sculpt: boolean;
	// Made small, for a phone's game (see headGeo.ts HEAD_SMALL).
	small?: boolean;
	// And only ever cast (see headGeo.ts HeadTone `castOnly`).
	castOnly?: boolean;
};
// What it is made of: his face's drawings for its pictures (see layersFrom)
// and the rest of what makes it (see headGeo.ts HeadTone).
export type HeadPlan = { tiles: string[]; tone: HeadTone };
export const headPlan = async ({
	face,
	colors,
	capOn,
	bare,
	grow,
	beards,
	drawn: drawnHead,
	sculpt,
	small,
	castOnly,
}: HeadAsk): Promise<HeadPlan> => {
	// (What he wears on his head not drawn on it: a headband, goggles, a
	// mask - see headWear.ts.)
	const worn = drawnHead || bare ? wornOnHead(face, colors) : undefined;
	// (Nor hair cut to a shade: faces.js draws no hair of it, a shadow on his
	// scalp - see stubble.ts.)
	const shade = drawnHead && grow && !bare && !!hairStyle(face.hair?.id).thin;
	const drawn: FaceConfig = {
		...face,
		...((bare || shade) && {
			hair: { ...face.hair, id: "bald" },
			hairBg: { ...face.hairBg, id: "none" },
		}),
		...(worn?.band && { accessories: { ...face.accessories, id: "none" } }),
		...(drawnHead &&
			(worn?.eyes || worn?.mask) && {
				glasses: { ...face.glasses, id: "none" },
			}),
	};
	const straps = strapsOf(worn);
	// (No cap off the court: as drawn - see overridesOf.)
	const parts = drawnHead
		? facePartsOf(
				capOn || !CAPS.has(drawn.accessories?.id)
					? drawn
					: { ...drawn, accessories: { id: "none" } },
			)
		: undefined;
	// (His beard real hair, grown out of his skin - see beard3d.ts - not
	// drawn on his face: its drawing only where it grows.)
	const beard = drawnHead && beards ? grownBeard(drawn) : undefined;
	const undrawn = parts ? await undrawnOf(parts) : new Set<string>();
	if (beard) {
		undrawn.add("facialHair");
	}
	// (His eyes real ones, made from their own drawing - see faceReal.ts -
	// his mouth shut with real lips (see headGeo.ts paintMouth), and his
	// brows real hair: see beard3d.ts.)
	if (drawnHead) {
		undrawn.add("eye");
		undrawn.add("eyebrow");
		undrawn.add("mouth");
	}
	const tone = headColors(drawn);
	// (His hair real hair, grown out of his head - see hairGrown.ts - on a
	// head built round his drawing, bald under it; not under a cap. Only
	// cuts groomed in cards so far - see hairCards.ts; the rest drawn.)
	const growing =
		grow &&
		!!drawn.hair?.id &&
		Object.hasOwn(CARD_FILES, drawn.hair.id) &&
		drawnHead &&
		!bare &&
		!(capOn && CAPS.has(drawn.accessories?.id)) &&
		(longGrown(drawn.hair?.id) || tone.cut !== "long");
	// (Long hair, grown, hangs down round the back of his head on its own -
	// see hairGrown.ts grownCurtain: not what is drawn of it behind him.
	// Nor, grown short, any drawn behind him - shaggy hair behind his
	// cornrows: his head is bald under his hair, and what is drawn behind
	// him made a flap of it past his jaw, its ragged edge his skin's (Alex,
	// 2026-12-16).)
	const grownLong =
		longGrown(drawn.hair?.id) &&
		drawnHead &&
		!bare &&
		hairCut(drawn.hair?.id) === "long"
			? !!cutOf(drawn.hair?.id)?.hang
			: false;
	const noBg = grownLong || (growing && tone.cut !== "long");
	const rows = drawnHead && !bare && !!cutOf(drawn.hair?.id)?.rows;
	const shaped: FaceConfig =
		noBg || rows
			? {
					...drawn,
					...(noBg && { hairBg: { ...drawn.hairBg, id: "none" } }),
					...(rows && {
						hair: {
							...drawn.hair,
							id: lookId("hair", drawn.hair.id, rowsWhole, ROWS_WHOLE),
						},
					}),
				}
			: drawn;
	const tiles = layersSvg(
		shaped,
		colors,
		capOn,
		undrawn,
		drawnHead,
		growing,
	);
	const grown = growing
		? grownOf(
				cutBehind(drawn.hair?.id, drawn.hairBg?.id),
				bytes(tone.hair, DEFAULT_HAIR),
				bytes(tone.skin, DEFAULT_SKIN),
				{
					...tone.style,
					long: tone.cut === "long",
					tied: !!CARD_FILES[drawn.hair?.id ?? ""]?.tied,
					flip: !!drawn.hair?.flip,
				},
			)
		: undefined;
	if (grown && straps.length > 0) {
		grown.under = straps;
	}
	const skin = bytes(tone.skin, DEFAULT_SKIN);
	const hair = bytes(tone.hair, DEFAULT_HAIR);
	return {
		tiles,
		tone: {
			skin,
			hair,
			bald: tone.cut === "bald",
			long: tone.cut === "long",
			nose: noseOf(face),
			cut: tone.style,
			ear: face.ear?.id,
			earSize: face.ear?.size,
			sculpt: sculpt && !drawnHead,
			drawn: drawnHead,
			...(small && { small }),
			...(castOnly && { castOnly }),
			...(drawnHead && {
				iris: irisOf(
					skin,
					hair,
					`${face.eye?.id}|${face.head?.id}|${face.nose?.id}|${face.mouth?.id}|${face.fatness}`,
				),
			}),
			...(parts && { parts }),
			...(drawnHead && face.mouth.height && { lips: face.mouth.height }),
			...(beard && { beard }),
			...(drawnHead && {
				stubble: stubbleDark(face),
				stubbleHair: bytes(whiskerColor(face), DEFAULT_HAIR),
				shaved: hairCut(face.hair?.id) === "bald",
				...((shade || (growing && tone.style.fade)) && {
					faded: shade ? ("all" as const) : ("fade" as const),
				}),
			}),
			...(grown && { grow: grown }),
			...(worn && drawnHead && { worn }),
		},
	};
};
