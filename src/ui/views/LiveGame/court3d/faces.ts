import { display, svgs, type FaceConfig } from "facesjs";
import { stubbleShave } from "../../../../common/stubbleShade.ts";
import {
	headField,
	headMeshes,
	type HeadDeep,
	type HeadLayers,
	type HeadNose,
	MOUTH_PART,
} from "./headGeo.ts";
import { HEAD_SCULPT, loadSculpt, sculptDeep } from "./headSculpt.ts";
import { buildHeadDeep } from "./headWorker.ts";
import { beardOf } from "./beard3d.ts";
import { cutOf, grownOf } from "./hairGrown.ts";
import { betweenFrames } from "./betweenFrames.ts";
import { facePartsOf, loadParts, undrawnOf } from "./faceParts.ts";
import { CARD_FILES, loadCards } from "./hairCards.ts";
import { LOOK as GL_LOOK } from "./gpu/look.ts";
import { HEADS } from "./gpu/setting.ts";

// EACH PLAYER'S HEAD, ready to draw: his faces.js face drawn once into a
// small canvas, cropped to the head, so the court can stamp it on
// his shoulders every frame for the cost of one image copy.

export type HeadSprite = {
	img: HTMLCanvasElement;
	// The middle of his face in it, and its height from crown to chin (px).
	cx: number;
	cy: number;
	h: number;
	// His face as it goes onto his head, if he is drawn as a man (see
	// meshBody.ts).
	tex?: FaceTex;
	// His head with depth, made from his face's drawing (a trial - see
	// headGeo.ts, gpu/look.ts `head3d`).
	deep?: HeadDeep;
};

// HIS FACE FOR HIS HEAD (see sculpt.ts): faces.js's drawing of him, as
// plain pixels - what is on his face (his eyes, brows, nose, mouth, beard,
// lines, headband: RGBA), and apart from that where his hair is (how much,
// a byte a pixel) - over the part of its 400 x 600 box from (x0, y0),
// `scale` pixels to its unit. And where his hair comes to: down his
// forehead, down by his temples.
export type FaceTex = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	feat: Uint8ClampedArray;
	hair: Uint8ClampedArray;
	hairFront: number;
	hairSide: number;
};
const TEX = { x: 20, y: 40, w: 360, h: 520, scale: 0.4 };

// faces.js draws in a 400 x 600 box: the head is centered near (200, 300),
// about 400 units from the top of the hair to the chin, with the shoulders and
// jersey below it.
const CROP = { x: 20, y: 60, w: 360, h: 445 };
const FACE_CENTER = { x: 200, y: 300 };
const FACE_H = 400;
const SCALE = 0.6;

const loadImage = (src: string) =>
	new Promise<HTMLImageElement>((resolve, reject) => {
		const img = new Image();
		img.crossOrigin = "anonymous";
		img.decoding = "async";
		img.onload = () => {
			resolve(img);
		};
		img.onerror = () => {
			reject(new Error("image failed"));
		};
		img.src = src;
	});

// Nobody plays in a cap (or a Santa hat): off it comes. Headbands and eye
// black stay - they belong on a court.
const CAPS = new Set(["hat", "hat2", "hat3", "santa-hat"]);

const overridesOf = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn: boolean,
) => {
	const shave = stubbleShave(face.head?.shave, face.hair?.color);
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

// faces.js's drawing of a face, as it writes it (an SVG, 400 x 600).
const faceSvg = (face: FaceConfig, overrides: Record<string, unknown>) => {
	// faces.js measures its parts as it draws, so it draws into the page (out
	// of sight), and the result is copied out.
	const holder = document.createElement("div");
	holder.style.cssText =
		"position:fixed;left:-10000px;top:0;width:400px;height:600px;visibility:hidden;pointer-events:none";
	document.body.append(holder);
	try {
		// display() writes the overrides into the face it is given.
		// Just his head: no shoulders or jersey, no neck - the body draws its own.
		display(holder, structuredClone(face), {
			...overrides,
			body: { id: "none" },
			jersey: { id: "none" },
		} as any);
		return holder.innerHTML
			.replace('width="100%"', 'width="400"')
			.replace('height="100%"', 'height="600"');
	} finally {
		holder.remove();
	}
};
const svgImage = async (svg: string) => {
	if (!svg.includes("xmlns=")) {
		svg = svg.replace("<svg", '<svg xmlns="http://www.w3.org/2000/svg"');
	}
	const url = URL.createObjectURL(
		new Blob([svg], { type: "image/svg+xml;charset=utf-8" }),
	);
	try {
		return await loadImage(url);
	} finally {
		URL.revokeObjectURL(url);
	}
};
// And as a picture.
const faceImage = (face: FaceConfig, overrides: Record<string, unknown>) =>
	svgImage(faceSvg(face, overrides));

const faceSprite = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	// (Unless it is what he is there in: a draft pick's - see cap.ts.)
	capOn = false,
): Promise<HeadSprite> => {
	const img = await faceImage(face, overridesOf(face, colors, capOn));
	const canvas = document.createElement("canvas");
	canvas.width = Math.round(CROP.w * SCALE);
	canvas.height = Math.round(CROP.h * SCALE);
	// Kept in plain memory, not on the graphics card: it is only ever
	// drawn onto the sheet each new picture of him is made on (see
	// sprite.ts), which is in plain memory - and a picture on the card
	// drawn onto one in plain memory is copied back off the card first,
	// every time (a stall of the whole page, each new pose of each man).
	const ctx = canvas.getContext("2d", { willReadFrequently: true })!;
	ctx.drawImage(
		img,
		CROP.x,
		CROP.y,
		CROP.w,
		CROP.h,
		0,
		0,
		canvas.width,
		canvas.height,
	);
	// (Settled into plain pixels now, not kept as a drawing of the face
	// to be done over whenever it is drawn from.)
	ctx.putImageData(ctx.getImageData(0, 0, canvas.width, canvas.height), 0, 0);
	return {
		img: canvas,
		cx: (FACE_CENTER.x - CROP.x) * SCALE,
		cy: (FACE_CENTER.y - CROP.y) * SCALE,
		h: FACE_H * SCALE,
	};
};

// His face for his head: drawn twice more - just what is on his face, then
// just his hair - each as plain pixels.
const NONE = { id: "none" };
export const faceTex = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn = false,
): Promise<FaceTex> => {
	const base = overridesOf(face, colors, capOn);
	const w = Math.round(TEX.w * TEX.scale);
	const h = Math.round(TEX.h * TEX.scale);
	const canvas = document.createElement("canvas");
	canvas.width = w;
	canvas.height = h;
	const ctx = canvas.getContext("2d", { willReadFrequently: true })!;
	const layer = async (only: Record<string, unknown>) => {
		const img = await faceImage(face, { ...base, ...only });
		ctx.clearRect(0, 0, w, h);
		ctx.drawImage(img, TEX.x, TEX.y, TEX.w, TEX.h, 0, 0, w, h);
		return ctx.getImageData(0, 0, w, h).data;
	};
	const feat = await layer({
		head: { ...(base.head as object), id: "none" },
		ear: NONE,
		hair: NONE,
		hairBg: NONE,
	});
	// (Not the hair behind his head - with no head in front of it, it would
	// be all over his face: round the back, his haircut is his own.)
	const hairRGBA = await layer({
		head: { ...(base.head as object), id: "none" },
		hairBg: NONE,
		ear: NONE,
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
	});
	const hair = new Uint8ClampedArray(w * h);
	for (let i = 0; i < w * h; i++) {
		hair[i] = hairRGBA[i * 4 + 3]!;
	}
	// Where his hair comes down to: in the middle of his forehead, and by
	// his temples (faces.js units).
	const lowest = (x0: number, x1: number, below: number) => {
		let y = -1;
		for (let py = 0; py < h; py++) {
			const fy = TEX.y + py / TEX.scale;
			if (fy > below) {
				break;
			}
			for (let fx = x0; fx <= x1; fx += 4) {
				const px = Math.round((fx - TEX.x) * TEX.scale);
				if (hair[py * w + px]! > 128) {
					y = fy;
				}
			}
		}
		return y;
	};
	return {
		w,
		h,
		x0: TEX.x,
		y0: TEX.y,
		scale: TEX.scale,
		feat,
		hair,
		hairFront: lowest(176, 224, 300),
		hairSide: Math.max(lowest(84, 96, 330), lowest(304, 316, 330)),
	};
};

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
	s.replace(
		/stroke="#000" stroke-width="4"/,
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
// (The six drawings of him, side by side in one: faces.js's own work, in
// the page - a gap between frames each, see inTurn.)
const layersSvg = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn: boolean,
	// (Parts of his had in 3D, not drawn - see faceParts.ts.)
	undrawn: ReadonlySet<string> = new Set(),
) => {
	const base = overridesOf(face, colors, capOn);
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
		return inTurn(async () => faceSvg(face, o));
	};
	const head = await only();
	// (The lines on his hair as drawn, or on the hair behind his head, by
	// themselves - not his hair cut to fit under a cap.)
	const hairLines = async (k: "hair" | "hairBg") =>
		(face[k]?.id ?? "none") === "none" ||
		(k === "hair" && capOn && CAPS.has(face.accessories?.id))
			? ""
			: inTurn(async () =>
					faceSvg(face, {
						...base,
						...NO_FEATURES,
						ear: NONE,
						hair: NONE,
						hairBg: NONE,
						head: { ...(base.head as object), id: "none" },
						[k]: { ...face[k], id: lookId(k, face[k].id, linesOnly, LINES) },
					}),
				);
	let whole = await inTurn(async () =>
		faceSvg(
			face,
			HEADS.drawn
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
		),
	);
	const line = /<path[^>]*>/.exec(head)?.[0];
	if (line) {
		whole = whole.replace(
			line,
			line.replace(/stroke-width="[^"]*"/, 'stroke-width="0"'),
		);
	}
	const tiles = [
		whole,
		head,
		await only("ear"),
		await only("hair"),
		await only("hairBg"),
		BANDS.has(face.accessories?.id) ? await only("accessories") : "",
		await only("eyeLine", "smileLine", "miscLine"),
		(face.eye?.id ?? "none") === "none"
			? ""
			: await inTurn(async () =>
					faceSvg(face, {
						...base,
						...NO_FEATURES,
						ear: NONE,
						hair: NONE,
						hairBg: NONE,
						head: { ...(base.head as object), id: "none" },
						eye: { id: lookId("eye", face.eye.id, eyeOpen, EYE_OPEN) },
					}),
				),
		(face.eyebrow?.id ?? "none") === "none"
			? ""
			: await inTurn(async () =>
					faceSvg(face, {
						...base,
						...NO_FEATURES,
						ear: NONE,
						hair: NONE,
						hairBg: NONE,
						head: { ...(base.head as object), id: "none" },
						eyebrow: {
							...(base.eyebrow as object | undefined),
							id: lookId("eyebrow", face.eyebrow.id, unlined, BROWS),
						},
					}),
				),
		(face.mouth?.id ?? "none") === "none"
			? ""
			: await inTurn(async () =>
					faceSvg(face, {
						...base,
						...NO_FEATURES,
						ear: NONE,
						hair: NONE,
						hairBg: NONE,
						head: { ...(base.head as object), id: "none" },
						mouth: {
							...(base.mouth as object | undefined),
							id: lookId("mouth", face.mouth.id, mouthParts, MOUTH_PARTS),
						},
					}),
				),
		(face.facialHair?.id ?? "none") === "none"
			? ""
			: await inTurn(async () =>
					faceSvg(face, {
						...base,
						...NO_FEATURES,
						ear: NONE,
						hair: NONE,
						hairBg: NONE,
						head: { ...(base.head as object), id: "none" },
						facialHair: {
							...(base.facialHair as object | undefined),
							id: lookId("facialHair", face.facialHair.id, beardOwn, BEARD),
						},
					}),
				),
		await hairLines("hair"),
		await hairLines("hairBg"),
	];
	return `<svg xmlns="http://www.w3.org/2000/svg" width="${DEEP.w * TILES}" height="${DEEP.h}" viewBox="0 0 ${DEEP.w * TILES} ${DEEP.h}">${tiles
		.map((t, i) =>
			t.replace(/\swidth="[^"]*"/, ` x="${DEEP.w * i}" width="${DEEP.w}"`),
		)
		.join("")}</svg>`;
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
// (And as plain pixels, each apart.)
const layersOf = async (svg: string): Promise<HeadLayers> => {
	const img = await svgImage(svg);
	const w = Math.round(DEEP.w * DEEP.scale);
	const h = Math.round(DEEP.h * DEEP.scale);
	const canvas = document.createElement("canvas");
	canvas.width = w * TILES;
	canvas.height = h;
	const ctx = canvas.getContext("2d", { willReadFrequently: true })!;
	ctx.drawImage(img, 0, 0, canvas.width, h);
	const all = ctx.getImageData(0, 0, canvas.width, h).data;
	// (Its pixels let go of now, not whenever the canvas is collected: some
	// 4.5 MB a face, a game's 60 faces coming in over its first minutes -
	// counted against what a phone lets the page have till then, see
	// gpu/heads3d.ts Tier.)
	canvas.width = 0;
	canvas.height = 0;
	const pic = new Uint8ClampedArray(w * h * 4);
	const masks = Array.from({ length: TILES - 1 }, () => new Uint8Array(w * h));
	// (And in his mouth's picture, which part of it each pixel is; his
	// beard's, its colors.)
	const mouth = new Uint8Array(w * h);
	const beard = new Uint8ClampedArray(w * h * 4);
	// (And in his brows' picture, their color: the mean of it where solid.)
	const brow = [0, 0, 0, 0];
	// (And in his eyes' picture, where it is dark: his pupils.)
	const pupils = new Uint8Array(w * h);
	for (let y = 0; y < h; y++) {
		const row = y * w * TILES * 4;
		pic.set(all.subarray(row, row + w * 4), y * w * 4);
		for (let k = 0; k < masks.length; k++) {
			const m = masks[k]!;
			const from = row + (k + 1) * w * 4 + 3;
			for (let x = 0; x < w; x++) {
				m[y * w + x] = all[from + x * 4]!;
			}
			if (k === 9) {
				beard.set(all.subarray(from - 3, from - 3 + w * 4), y * w * 4);
			}
			if (k === 8) {
				for (let x = 0; x < w; x++) {
					const o = from + x * 4;
					mouth[y * w + x] = all[o]! >= 128 ? partOf(all, o - 3) : 0;
				}
			}
			if (k === 7) {
				for (let x = 0; x < w; x++) {
					const o = from + x * 4;
					if (all[o]! >= 250) {
						brow[0]! += all[o - 3]!;
						brow[1]! += all[o - 2]!;
						brow[2]! += all[o - 1]!;
						brow[3]!++;
					}
				}
			}
			if (k === 6) {
				for (let x = 0; x < w; x++) {
					const a = all[from + x * 4]!;
					pupils[y * w + x] = a >= 128 && all[from + x * 4 - 3]! < 100 ? a : 0;
				}
			}
		}
	}
	return {
		w,
		h,
		x0: 0,
		y0: 0,
		scale: DEEP.scale,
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
	return {
		foot: 370 + (h * size) / 2,
		wide: w * size,
		big: profileOf(face).nose ?? 1,
		out,
		tip,
		flare,
		bridge,
		hump,
		up,
	};
};

// His head with depth, in its turns (see inTurn): each of his layers drawn,
// all made plain pixels, his shape worked out, the meshes of it made - a gap
// between frames each.
// WHO DRAWS HIS HAIR: his head, as drawn (see headGeo.ts), or a head of
// hair of its own over it (set by what draws that: true for a face whose
// hair it draws) - his head then bald under it (see HeadDeep `bare`). Not
// under a cap: his head's own.
export const headHair = {
	elsewhere: (_face: FaceConfig) => false,
};
// HIS BEARD AS REAL HAIR (see beard3d.ts): which of faces.js's it is, its
// color (his hair's, as faces.js colors it), and curled tight - his hair
// is, or, short or shaved, his skin is dark: the tight curl most such men's
// beards grow in.
const COILED =
	/^(afro|afro2|cornrows|curly|curly2|curly3|curlyFade1|curlyFade2|dreads|high|juice|blowoutFade)$/;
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
		/^(bald|short|short2|short3|short-bald|crop|crop-fade|crop-fade2|short-fade|short-fade-2|tall-fade|fauxhawk-fade|hair)$/.test(
			hairId,
		);
	return {
		id: id!,
		coil: COILED.test(hairId) || (plain && dark),
		color: bytes(face.hair?.color, DEFAULT_HAIR),
	};
};
export const loadHeadDeep = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn = false,
	// (His hair drawn elsewhere: his head bald.)
	bare = false,
	// (His hair real hair grown out of his head - see hairGrown.ts - if it
	// can be: not under a cap.)
	grow = true,
	// (His beard real hair - see beard3d.ts - if it can be; or drawn on his
	// face: the crowd's pictures, see fanHeads.tool.test.browser.ts.)
	beards = true,
): Promise<HeadDeep | undefined> => {
	// (Nor his headband: drawn with his hair, round it.)
	const drawn: FaceConfig = bare
		? {
				...face,
				hair: { ...face.hair, id: "bald" },
				hairBg: { ...face.hairBg, id: "none" },
				...(BANDS.has(face.accessories?.id)
					? { accessories: { ...face.accessories, id: "none" } }
					: {}),
			}
		: face;
	// (No cap off the court: as drawn - see overridesOf.)
	const parts = HEADS.drawn
		? facePartsOf(
				capOn || !CAPS.has(drawn.accessories?.id)
					? drawn
					: { ...drawn, accessories: { id: "none" } },
			)
		: undefined;
	// (His beard real hair, grown out of his skin - see beard3d.ts - not
	// drawn on his face: its drawing only where it grows.)
	const beard = HEADS.drawn && beards ? grownBeard(drawn) : undefined;
	const undrawn = parts ? await undrawnOf(parts) : new Set<string>();
	if (beard) {
		undrawn.add("facialHair");
	}
	// (Long hair, grown, hangs down round the back of his head on its own -
	// see hairGrown.ts grownCurtain: not what is drawn of it behind him.)
	const grownLong =
		longGrown(drawn.hair?.id) &&
		HEADS.drawn &&
		!bare &&
		hairCut(drawn.hair?.id) === "long"
			? !!cutOf(drawn.hair?.id)?.hang
			: false;
	const shaped: FaceConfig = grownLong
		? { ...drawn, hairBg: { ...drawn.hairBg, id: "none" } }
		: HEADS.drawn && !bare && drawn.hair?.id === "cornrows"
			? {
					...drawn,
					hair: {
						...drawn.hair,
						id: lookId("hair", "cornrows", rowsWhole, ROWS_WHOLE),
					},
				}
			: drawn;
	const svg = await layersSvg(shaped, colors, capOn, undrawn);
	const layers = await inTurn(() => layersOf(svg));
	const tone = headColors(drawn);
	// (His hair real hair, grown out of his head - see hairGrown.ts - on a
	// head built round his drawing, bald under it; not under a cap. Only
	// cuts groomed in cards so far - see hairCards.ts; the rest drawn.)
	const grown =
		grow &&
		!!drawn.hair?.id &&
		Object.hasOwn(CARD_FILES, drawn.hair.id) &&
		HEADS.drawn &&
		!bare &&
		!(capOn && CAPS.has(drawn.accessories?.id)) &&
		(longGrown(drawn.hair?.id) || tone.cut !== "long")
			? grownOf(
					drawn.hair?.id,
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
	// (His shape and its meshes off the page - see headWorker.ts; or here,
	// each in its turn.)
	const deep = await buildHeadDeep(
		layers,
		{
			skin: bytes(tone.skin, DEFAULT_SKIN),
			hair: bytes(tone.hair, DEFAULT_HAIR),
			bald: tone.cut === "bald",
			long: tone.cut === "long",
			nose: noseOf(face),
			cut: tone.style,
			ear: face.ear?.id,
			earSize: face.ear?.size,
			sculpt: HEAD_SCULPT.on && !HEADS.drawn,
			drawn: HEADS.drawn,
			...(parts && { parts }),
			...(beard && { beard }),
			...(grown && { grow: grown }),
		},
		async (l, t) => {
			if (t.sculpt) {
				const base = await loadSculpt();
				const deep = base
					? await inTurn(async () => sculptDeep(base, l, t)).catch(
							() => undefined,
						)
					: undefined;
				if (deep) {
					return deep;
				}
			}
			const kits = t.drawn && t.parts ? await loadParts(t.parts) : undefined;
			const cards = await loadCards(t.grow?.id);
			const field = await inTurn(async () => headField(l, t, kits));
			return field
				? inTurn(async () => headMeshes(field, undefined, cards))
				: undefined;
		},
	);
	if (deep && bare) {
		deep.bare = true;
		deep.face = face;
		deep.colors = colors;
	}
	return deep;
};

// How his hair sits on the back of his head, for drawing it from the side
// and from behind: none; cropped close to his skull (or standing up off the
// top of it - see HairStyle); full round his head, over his ears (an afro,
// a shag); or hanging down past his neck (long hair).
export type HairCut = "bald" | "short" | "big" | "long";
const BIG_HAIR = /^(afro$|shaggy|emo$)/;
// (Not female11: swept up, cut short to his ears.)
const LONG_HAIR = /^(longHair|female(?!(8|11)$))/;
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
	[/^cornrows$/, { height: 0.04, top: "smooth", rows: true }],
	[/^crop-fade/, { height: 0.08, top: "smooth", fade: true }],
	[/^curlyFade/, { height: 0.2, top: "curly", fade: true }],
	[/^curly/, { height: 0.26, top: "curly" }],
	[/^dreads$/, { height: 0.12, top: "curly", bun: true }],
	[/^faux-?hawk/, { height: 0.34, top: "spiky", strip: true, fade: true }],
	[/^female8$/, { height: 0.1, top: "smooth", bun: true }],
	[/^(high|juice)$/, { height: 0.58, top: "flat" }],
	[/^tall-fade$/, { height: 0.46, top: "flat", fade: true }],
	[/^(messy|spike)/, { height: 0.24, top: "spiky" }],
	[/^shaggy/, { height: 0.2, top: "spiky" }],
	[/^short-bald$/, { height: 0.04, top: "smooth", crown: true }],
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
		const stache = /stache|^mustache|^beard|^fullgoatee/i.test(beard);
		out.lip = stache;
		out.jaw = /^(beard|neckbeard|honest-abe|chin-strap|logan|mutton)/.test(
			beard,
		);
		out.chin =
			/^(beard|fullgoatee|goatee|soul|neckbeard|honest-abe|chin-strap)/.test(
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

export type HeadLook = {
	sprite?: HeadSprite;
	skin: string;
	hair: string;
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

// One face drawn at a time, each between two frames of its own: faces.js
// lays each one out in the page as it draws it, and a whole roster's
// arriving at once held up the game's first frames by a tenth of a second
// and more.
// (Just after one of the game's frames, if it is being drawn: not one of a
// fast screen's in between - see betweenFrames.ts.)
let turn: Promise<unknown> = Promise.resolve();
const faceTurns = betweenFrames();
const nextTurn = () =>
	new Promise<void>((resolve) => {
		faceTurns(resolve);
	});
const inTurn = <T>(draw: () => Promise<T>): Promise<T> => {
	const mine = turn.then(nextTurn).then(draw);
	turn = mine.catch(() => undefined);
	return mine;
};

// His face for his head, drawn in its turn (see inTurn) - for a head drawn
// before he was wanted as a man.
export const loadFaceTex = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
): Promise<FaceTex> => inTurn(() => faceTex(face, colors));

export const loadHead = async (
	face: FaceConfig | undefined,
	colors: [string, string, string] | undefined,
	capOn = false,
	// (His face for his head too, if he is drawn as a man - see sculpt.ts.)
	withTex = false,
	// (And his head with depth - see headGeo.ts: wherever he is drawn, a
	// game or any scene, once they are on - see gpu/look.ts `head3d`.)
	withDeep = GL_LOOK.head3d,
): Promise<{ sprite?: HeadSprite; skin?: string }> => {
	try {
		if (face) {
			const sprite = await inTurn(() => faceSprite(face, colors, capOn));
			if (withTex) {
				sprite.tex = await inTurn(() => faceTex(face, colors, capOn));
			}
			if (withDeep) {
				// (After his head's picture, and everybody else's: his head as it
				// always was until it is in.)
				const capped = capOn && CAPS.has(face.accessories?.id);
				const bare = !capped && headHair.elsewhere(face);
				void loadHeadDeep(face, colors, capOn, bare).then(
					(deep) => {
						sprite.deep = deep;
					},
					() => undefined,
				);
			}
			return { sprite };
		}
	} catch {
		// A face that will not draw just leaves him with a plain head.
	}
	return {};
};
