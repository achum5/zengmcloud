import { svgs, type FaceConfig } from "facesjs";
import { svgPathBbox } from "svg-path-bbox";
import { completeFace } from "../../../../common/faceSlots.ts";

// FACES.JS'S DRAWING OF A FACE, WRITTEN WITHOUT A PAGE: what its display()
// writes into the page, the same SVG - but written as a string, here or in a
// worker (see headWorker.ts), not laid out in the page. faces.js places,
// turns and sizes each part round its box as the page measures it
// (getBBox), so display() has to draw in the page: each part a layout of
// the whole page, a face some 10 to 20 ms on a phone, the dozen drawings of
// each man's head (see faces.ts layersSvg) a few hundred - in the game's
// first minute, between its frames. Each part's box is worked out here from
// its shapes instead, as the page does (each shape's own outline, through
// its transform; not its stroke; nothing in <defs>), and kept: each shape
// the same box in every face.
//
// Line for line faces.js 5.0.4's display() and drawFeature() (its
// src/display.ts), checked against it in the page: see
// faceSvg.test.browser.ts.

// ---- A drawing as a little tree of elements (all display() needs of the
// page's).
type El = {
	tag: string;
	attrs: Map<string, string>;
	kids: Node[];
};
type Node = El | string;

const ATTR = /([\w:-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')/g;
const TOKEN =
	/<(\/?)([A-Za-z][\w:-]*)((?:\s+[\w:-]+\s*=\s*(?:"[^"]*"|'[^']*'))*)\s*(\/?)>|<!--[\S\s]*?-->|([^<]+)/g;

const parse = (xml: string): Node[] => {
	const top: Node[] = [];
	const open: El[] = [];
	const into = () => open.at(-1)?.kids ?? top;
	for (const m of xml.matchAll(TOKEN)) {
		const [, close, tag, attrs, selfClose, text] = m;
		if (text !== undefined) {
			into().push(text);
		} else if (tag === undefined) {
			// (A comment.)
			continue;
		} else if (close) {
			// (Up to the element it closes.)
			const at = open.findLastIndex((e) => e.tag === tag);
			if (at >= 0) {
				open.length = at;
			}
		} else {
			const el: El = { tag, attrs: new Map(), kids: [] };
			for (const a of (attrs ?? "").matchAll(ATTR)) {
				el.attrs.set(a[1]!, a[2] ?? a[3] ?? "");
			}
			into().push(el);
			if (!selfClose) {
				open.push(el);
			}
		}
	}
	return top;
};

const write = (n: Node): string => {
	if (typeof n === "string") {
		return n;
	}
	let s = `<${n.tag}`;
	for (const [k, v] of n.attrs) {
		s += ` ${k}="${v}"`;
	}
	return n.kids.length === 0
		? `${s}/>`
		: `${s}>${n.kids.map(write).join("")}</${n.tag}>`;
};

// ---- Its boxes, as the page's getBBox has them: x0, y0, x1, y1.
type Box = [number, number, number, number];
type Affine = [number, number, number, number, number, number];
const ID: Affine = [1, 0, 0, 1, 0, 0];
const times = (m: Affine, n: Affine): Affine => [
	m[0] * n[0] + m[2] * n[1],
	m[1] * n[0] + m[3] * n[1],
	m[0] * n[2] + m[2] * n[3],
	m[1] * n[2] + m[3] * n[3],
	m[0] * n[4] + m[2] * n[5] + m[4],
	m[1] * n[4] + m[3] * n[5] + m[5],
];
const NUM = /[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/gi;
const transformOf = (t: string | undefined): Affine => {
	let m = ID;
	if (!t) {
		return m;
	}
	for (const [, type, args] of t.matchAll(/(\w+)\s*\(([^)]*)\)/g)) {
		const n = (args!.match(NUM) ?? []).map(Number);
		const [a = 0, b, c = 0] = n;
		let o: Affine | undefined;
		if (type === "matrix" && n.length === 6) {
			o = n as Affine;
		} else if (type === "translate") {
			o = [1, 0, 0, 1, a, b ?? 0];
		} else if (type === "scale") {
			o = [a, 0, 0, b ?? a, 0, 0];
		} else if (type === "rotate") {
			const r = (a * Math.PI) / 180;
			const cos = Math.cos(r);
			const sin = Math.sin(r);
			const cx = b ?? 0;
			o = [
				cos,
				sin,
				-sin,
				cos,
				cx - cos * cx + sin * c,
				c - sin * cx - cos * c,
			];
		} else if (type === "skewX") {
			o = [1, 0, Math.tan((a * Math.PI) / 180), 1, 0, 0];
		} else if (type === "skewY") {
			o = [1, Math.tan((a * Math.PI) / 180), 0, 1, 0, 0];
		}
		if (o) {
			m = times(m, o);
		}
	}
	return m;
};
const mapped = (m: Affine, [x0, y0, x1, y1]: Box): Box => {
	if (m === ID) {
		return [x0, y0, x1, y1];
	}
	const xs = [x0, x1, x0, x1];
	const ys = [y0, y0, y1, y1];
	const px = xs.map((x, i) => m[0] * x + m[2] * ys[i]! + m[4]);
	const py = xs.map((x, i) => m[1] * x + m[3] * ys[i]! + m[5]);
	return [Math.min(...px), Math.min(...py), Math.max(...px), Math.max(...py)];
};
// (Each path's box, worked out once: the same shapes in every face.)
const pathBoxes = new Map<string, Box | undefined>();
const pathBox = (d: string) => {
	if (!pathBoxes.has(d)) {
		let box: Box | undefined;
		try {
			box = svgPathBbox(d) as Box;
		} catch {
			box = undefined;
		}
		pathBoxes.set(d, box && box.every(Number.isFinite) ? box : undefined);
	}
	return pathBoxes.get(d);
};
const num = (el: El, k: string) =>
	Number.parseFloat(el.attrs.get(k) ?? "0") || 0;
// (Not drawn where they are: not in any box.)
const UNSEEN = new Set([
	"defs",
	"linearGradient",
	"radialGradient",
	"filter",
	"clipPath",
	"mask",
	"pattern",
	"marker",
	"symbol",
	"style",
	"title",
	"desc",
	"metadata",
]);
const shapeBox = (el: El): Box | undefined => {
	switch (el.tag) {
		case "path": {
			const d = el.attrs.get("d");
			return d ? pathBox(d) : undefined;
		}
		case "circle":
		case "ellipse": {
			const cx = num(el, "cx");
			const cy = num(el, "cy");
			const rx = num(el, el.tag === "circle" ? "r" : "rx");
			const ry = num(el, el.tag === "circle" ? "r" : "ry");
			return rx > 0 && ry > 0
				? [cx - rx, cy - ry, cx + rx, cy + ry]
				: undefined;
		}
		case "rect": {
			const x = num(el, "x");
			const y = num(el, "y");
			const w = num(el, "width");
			const h = num(el, "height");
			return w > 0 && h > 0 ? [x, y, x + w, y + h] : undefined;
		}
		case "line":
			return [
				Math.min(num(el, "x1"), num(el, "x2")),
				Math.min(num(el, "y1"), num(el, "y2")),
				Math.max(num(el, "x1"), num(el, "x2")),
				Math.max(num(el, "y1"), num(el, "y2")),
			];
		case "polyline":
		case "polygon": {
			const p = (el.attrs.get("points")?.match(NUM) ?? []).map(Number);
			if (p.length < 2) {
				return undefined;
			}
			const xs = p.filter((_, i) => i % 2 === 0);
			const ys = p.filter((_, i) => i % 2 === 1);
			return [
				Math.min(...xs),
				Math.min(...ys),
				Math.max(...xs),
				Math.max(...ys),
			];
		}
	}
	return undefined;
};
// (An element's box in its own terms - not through its own transform, as
// getBBox has it: its children's, each through theirs.)
const boxOf = (el: El): Box | undefined => {
	const own = shapeBox(el);
	if (own) {
		return own;
	}
	let out: Box | undefined;
	for (const k of el.kids) {
		if (typeof k === "string" || UNSEEN.has(k.tag)) {
			continue;
		}
		const b = boxOf(k);
		if (!b) {
			continue;
		}
		const m = mapped(transformOf(k.attrs.get("transform")), b);
		out = out
			? [
					Math.min(out[0], m[0]),
					Math.min(out[1], m[1]),
					Math.max(out[2], m[2]),
					Math.max(out[3], m[3]),
				]
			: m;
	}
	return out;
};
// (In single floats, as the page keeps them.)
const f32 = Math.fround;
const getBBox = (el: El) => {
	const [x0, y0, x1, y1] = (boxOf(el) ?? [0, 0, 0, 0]).map(f32) as Box;
	return { x: x0, y: y0, width: f32(x1 - x0), height: f32(y1 - y0) };
};

// ---- faces.js's display(), on that tree.
const addTransform = (el: El, t: string) => {
	const old = el.attrs.get("transform");
	el.attrs.set("transform", `${old ? `${old} ` : ""}${t}`);
};
const rotateCentered = (el: El, angle: number) => {
	const b = getBBox(el);
	const cx = b.x + b.width / 2;
	const cy = b.y + b.height / 2;
	addTransform(el, `rotate(${angle} ${cx} ${cy})`);
};
const scaleStrokeWidthAndChildren = (n: Node, factor: number) => {
	if (typeof n === "string" || n.tag === "style") {
		return;
	}
	const w = n.attrs.get("stroke-width");
	if (w) {
		n.attrs.set("stroke-width", String(Number.parseFloat(w) / factor));
	}
	for (const k of n.kids) {
		scaleStrokeWidthAndChildren(k, factor);
	}
};
const scaleCentered = (el: El, x: number, y: number) => {
	const b = getBBox(el);
	const cx = b.x + b.width / 2;
	const cy = b.y + b.height / 2;
	const tx = (cx * (1 - x)) / x;
	const ty = (cy * (1 - y)) / y;
	addTransform(el, `scale(${x} ${y}) translate(${tx} ${ty})`);
	if (
		Math.abs(x) !== 1 ||
		Math.abs(y) !== 1 ||
		Math.abs(x) + Math.abs(y) !== 2
	) {
		scaleStrokeWidthAndChildren(el, (Math.abs(x) + Math.abs(y)) / 2);
	}
};
type Align = "left" | "right" | "center" | "top" | "bottom";
const translate = (
	el: El,
	x: number,
	y: number,
	xAlign: Align = "center",
	yAlign: Align = "center",
) => {
	const b = getBBox(el);
	const cx =
		xAlign === "left"
			? b.x
			: xAlign === "right"
				? b.x + b.width
				: b.x + b.width / 2;
	const cy =
		yAlign === "top"
			? b.y
			: yAlign === "bottom"
				? b.y + b.height
				: b.y + b.height / 2;
	addTransform(el, `translate(${x - cx} ${y - cy})`);
};
const fatScale = (fatness: number) => 0.8 + 0.2 * fatness;

type Info = {
	name: string;
	positions: ([number, number] | null)[];
	scaleFatness?: boolean;
};
const FEATURES: Info[] = [
	{ name: "hairBg", positions: [null], scaleFatness: true },
	{ name: "body", positions: [null] },
	{ name: "jersey", positions: [null] },
	{
		name: "ear",
		positions: [
			[55, 325],
			[345, 325],
		],
		scaleFatness: true,
	},
	{ name: "head", positions: [null], scaleFatness: true },
	{ name: "eyeLine", positions: [null] },
	{
		name: "smileLine",
		positions: [
			[150, 435],
			[250, 435],
		],
	},
	{ name: "miscLine", positions: [null] },
	{ name: "facialHair", positions: [null], scaleFatness: true },
	{
		name: "eye",
		positions: [
			[140, 310],
			[260, 310],
		],
	},
	{
		name: "eyebrow",
		positions: [
			[140, 270],
			[260, 270],
		],
	},
	{ name: "mouth", positions: [[200, 440]] },
	{ name: "nose", positions: [[200, 370]] },
	{ name: "hair", positions: [null], scaleFatness: true },
	{ name: "glasses", positions: [null], scaleFatness: true },
	{ name: "accessories", positions: [null], scaleFatness: true },
];
const HATS = ["hat", "hat2", "hat3", "santa-hat"];
const HAT_SHORT = [
	"afro",
	"afro2",
	"curly",
	"curly2",
	"curly3",
	"faux-hawk",
	"hair",
	"high",
	"juice",
	"messy-short",
	"messy",
	"middle-part",
	"parted",
	"shaggy1",
	"shaggy2",
	"short3",
	"spike",
	"spike2",
	"spike3",
	"spike4",
];
const HAT_FADE = [
	"blowoutFade",
	"curlyFade1",
	"curlyFade2",
	"dreads",
	"fauxhawk-fade",
	"tall-fade",
];
type Face = Record<string, any>;
const ALL = svgs as unknown as Record<string, Record<string, string>>;
const drawFeature = (svg: El, face: Face, info: Info) => {
	const feature = face[info.name];
	if (!feature || !ALL[info.name]) {
		return;
	}
	if (HATS.includes(face.accessories?.id) && info.name === "hair") {
		if (HAT_SHORT.includes(face.hair.id)) {
			face.hair.id = "short";
		} else if (HAT_FADE.includes(face.hair.id)) {
			face.hair.id = "short-fade";
		} else {
			return;
		}
	}
	let s = ALL[info.name]![feature.id];
	if (!s) {
		return;
	}
	if (feature.shave) {
		s = s
			.replaceAll("$[faceShave]", feature.shave)
			.replaceAll("$[headShave]", feature.shave);
	}
	s = s
		.replaceAll("$[skinColor]", face.body.color)
		.replaceAll("$[hairColor]", face.hair.color)
		.replaceAll("$[primary]", face.teamColors[0])
		.replaceAll("$[secondary]", face.teamColors[1])
		.replaceAll("$[accent]", face.teamColors[2]);
	const bodySize = face.body.size !== undefined ? face.body.size : 1;
	let last: El | undefined;
	for (let i = 0; i < info.positions.length; i++) {
		last = { tag: "g", attrs: new Map(), kids: parse(s) };
		svg.kids.push(last);
		const position = info.positions[i];
		if (position !== null && position !== undefined) {
			const xAlign: Align =
				feature.id === "nose4" || feature.id === "pinocchio"
					? feature.flip
						? "right"
						: "left"
					: "center";
			translate(last, position[0], position[1], xAlign);
		}
		if (Object.hasOwn(feature, "angle")) {
			rotateCentered(last, (i === 0 ? 1 : -1) * feature.angle);
		}
		const scale = Object.hasOwn(feature, "size") ? feature.size : 1;
		if (info.name === "body" || info.name === "jersey") {
			scaleCentered(last, bodySize, 1);
		} else if (feature.flip || i === 1) {
			scaleCentered(last, -scale, scale);
		} else if (scale !== 1) {
			scaleCentered(last, scale, scale);
		}
		if (info.scaleFatness && info.positions[0] !== null) {
			translate(last, 31 * (1 - face.fatness), 0, "left", "top");
		}
	}
	if (
		info.scaleFatness &&
		info.positions.length === 1 &&
		info.positions[0] === null &&
		last
	) {
		scaleCentered(last, fatScale(face.fatness), 1);
	}
};

// (faces.js's own: its overrides into a face, and the colors it falls back
// on.)
const override = (obj: Face | undefined, overrides: Face | undefined) => {
	if (!overrides || !obj) {
		return;
	}
	for (const [key, value] of Object.entries(overrides)) {
		if (key === "__proto__") {
			continue;
		}
		if (
			typeof value === "boolean" ||
			typeof value === "string" ||
			typeof value === "number" ||
			Array.isArray(value)
		) {
			obj[key] = value;
		} else if (Object.hasOwn(obj, key)) {
			override(obj[key], value);
		}
	}
};
const COLOR = /^[\d #%()+,./A-Za-z-]+$/;
const safeColor = (c: unknown, or: string) =>
	typeof c === "string" && COLOR.test(c) ? c : or;
const DEFAULT_TEAM = ["#89bfd3", "#7a1319", "#07364f"];
const WHITE_SKIN = "#f2d6cb";
const WHITE_HAIR = "#272421";

// His face as faces.js's display() draws it, as the SVG it writes (400 x 600,
// "100%" wide and high, as display() has it).
export const faceSvgString = (
	face: FaceConfig,
	overrides?: Record<string, unknown>,
): string => {
	// (Copied as faces.js copies it: what JSON keeps. Every slot filled, as
	// MyFace draws it - see common/faceSlots.ts.)
	// eslint-disable-next-line unicorn/prefer-structured-clone
	const f = JSON.parse(JSON.stringify(completeFace(face))) as Face;
	override(f, overrides);
	f.body.color = safeColor(f.body.color, WHITE_SKIN);
	f.hair.color = safeColor(f.hair.color, WHITE_HAIR);
	f.head.shave = safeColor(f.head.shave, "rgba(0,0,0,0)");
	f.teamColors = DEFAULT_TEAM.map((or, i) => safeColor(f.teamColors?.[i], or));
	const svg: El = {
		tag: "svg",
		attrs: new Map([
			["xmlns", "http://www.w3.org/2000/svg"],
			["version", "1.2"],
			["baseProfile", "tiny"],
			["width", "100%"],
			["height", "100%"],
			["viewBox", "0 0 400 600"],
			["preserveAspectRatio", "xMinYMin meet"],
		]),
		kids: [],
	};
	for (const info of FEATURES) {
		drawFeature(svg, f, info);
	}
	return write(svg);
};

// (For the test: each part's box as worked out here.)
export const boxOfSvg = (inner: string) =>
	getBBox({ tag: "g", attrs: new Map(), kids: parse(inner) });
