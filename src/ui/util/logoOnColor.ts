import {
	type PicSource,
	sourceSize,
} from "../views/LiveGame/court3d/canvases.ts";
// A TEAM'S LOGO KEPT IN SIGHT ON ITS OWN COLOR.
//
// A logo drawn in the team's color (UCLA's blue script, Indiana's crimson
// trident) vanishes on a panel of that color - a score bug's team end, a
// lead-in bar, an intro card. TV draws such a logo with a thin white (or,
// on a light panel, dark) keyline round it; here the same, only where the
// logo needs it:
// - the logo is looked at once (its outer edge and its whole body, by
//   brightness), and compared with what it sits on;
// - when its edge is lost against that and not enough of the rest stands
//   out to show its shape, a copy with the keyline is drawn once and kept
//   (a picture of its own, shown in place of the logo - nothing done per
//   frame).
// A logo that can't be read back (a site that won't allow it) is shown as
// it is.

import { useEffect, useState } from "react";
import { withReadableImage } from "../views/LiveGame/court3d/readableImage.ts";

// Red, green, blue 0-255; alpha 0-1.
export type RGBA = [number, number, number, number];

// What a logo sits on, where it's built of layers (a score bug's pieces):
// each layer in drawing order, with its place, and where the logo is.
export type BackdropLayer = {
	x: number;
	y: number;
	w: number;
	h: number;
	// CSS: a color, a gradient, or several (the first on top).
	background?: string;
	// A picture over its box (stretched), and how it blends.
	image?: string;
	blend?: string;
	opacity?: number;
};
export type Backdrop = {
	layers: BackdropLayer[];
	at: { x: number; y: number; w: number; h: number };
};

// ---- colors

const channel = (c: number) => {
	const s = c / 255;
	return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
};
export const luminance = ([r, g, b]: readonly number[]) =>
	0.2126 * channel(r!) + 0.7152 * channel(g!) + 0.0722 * channel(b!);
const contrast = (a: number, b: number) =>
	(Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);

const fromHex = (css: string): RGBA | undefined => {
	const m = /^#([\da-f]{3,8})$/i.exec(css.trim());
	if (!m) {
		return undefined;
	}
	let h = m[1]!;
	if (h.length === 3 || h.length === 4) {
		h = [...h].map((c) => c + c).join("");
	}
	if (h.length !== 6 && h.length !== 8) {
		return undefined;
	}
	const n = (i: number) => Number.parseInt(h.slice(i, i + 2), 16);
	return [n(0), n(2), n(4), h.length === 8 ? n(6) / 255 : 1];
};

let probe: HTMLSpanElement | undefined;
let dot: CanvasRenderingContext2D | null | undefined;
const colorCache = new Map<string, RGBA | undefined>();

// Any CSS color (named, rgb(), a relative "rgb(from ...)"), as the browser
// takes it; undefined where it doesn't.
export const cssColor = (css: string): RGBA | undefined => {
	const hex = fromHex(css);
	if (hex) {
		return hex;
	}
	if (colorCache.has(css)) {
		return colorCache.get(css);
	}
	let out: RGBA | undefined;
	if (typeof document !== "undefined") {
		if (!probe) {
			probe = document.createElement("span");
			probe.style.display = "none";
			document.body.append(probe);
		}
		probe.style.color = "";
		probe.style.color = css;
		if (probe.style.color !== "") {
			const computed = getComputedStyle(probe).color;
			if (dot === undefined) {
				const c = document.createElement("canvas");
				c.width = 1;
				c.height = 1;
				dot = c.getContext("2d", { willReadFrequently: true });
			}
			if (dot) {
				dot.clearRect(0, 0, 1, 1);
				dot.fillStyle = "#000";
				dot.fillStyle = computed;
				dot.fillRect(0, 0, 1, 1);
				const d = dot.getImageData(0, 0, 1, 1).data;
				out = [d[0]!, d[1]!, d[2]!, d[3]! / 255];
			}
		}
	}
	colorCache.set(css, out);
	return out;
};

// ---- what's behind the logo

// Split at the commas not inside brackets.
export const splitTop = (s: string): string[] => {
	const out: string[] = [];
	let depth = 0;
	let start = 0;
	for (let i = 0; i < s.length; i++) {
		const c = s[i];
		if (c === "(") {
			depth += 1;
		} else if (c === ")") {
			depth -= 1;
		} else if (c === "," && depth === 0) {
			out.push(s.slice(start, i).trim());
			start = i + 1;
		}
	}
	out.push(s.slice(start).trim());
	return out.filter((x) => x !== "");
};

const mix = (a: RGBA, b: RGBA, t: number): RGBA => {
	// (Premultiplied, as CSS gradients go.)
	const al = a[3] + (b[3] - a[3]) * t;
	if (al <= 0) {
		return [0, 0, 0, 0];
	}
	const ch = (i: number) =>
		(a[i]! * a[3] + (b[i]! * b[3] - a[i]! * a[3]) * t) / al;
	return [ch(0), ch(1), ch(2), al];
};

const SIDES: Record<string, number> = {
	"to top": 0,
	"to right": 90,
	"to bottom": 180,
	"to left": 270,
};

// A gradient's color at (fx, fy), shares of a box w x h. Linear ones as
// drawn; others, the middle of their colors.
export const gradientAt = (
	g: string,
	fx: number,
	fy: number,
	w: number,
	h: number,
	resolve: (css: string) => RGBA | undefined = cssColor,
): RGBA | undefined => {
	const m = /^(repeating-)?(linear|radial|conic)-gradient\(([\S\s]*)\)$/.exec(
		g.trim(),
	);
	if (!m) {
		return undefined;
	}
	const args = splitTop(m[3]!);
	let angle = 180;
	if (m[2] === "linear") {
		const first = args[0]!;
		const deg = /^(-?[\d.]+)deg$/.exec(first);
		if (deg) {
			angle = Number(deg[1]);
			args.shift();
		} else if (Object.hasOwn(SIDES, first)) {
			angle = SIDES[first]!;
			args.shift();
		}
	} else if (
		!/^(?:#|rgb|hsl|hwb|lab|lch|oklab|oklch|color|[a-z]+$)/i.test(args[0]!)
	) {
		// (A radial's shape and place, a conic's start.)
		args.shift();
	}
	const stops: { c: RGBA; at?: number }[] = [];
	for (const a of args) {
		const s = /^([\S\s]*\S)\s+(-?[\d.]+)%(?:\s+(-?[\d.]+)%)?$/.exec(a);
		const c = resolve(s ? s[1]! : a);
		if (!c) {
			return undefined;
		}
		stops.push({ c, at: s ? Number(s[2]) / 100 : undefined });
		if (s?.[3] !== undefined) {
			stops.push({ c, at: Number(s[3]) / 100 });
		}
	}
	if (stops.length === 0) {
		return undefined;
	}
	// (Unplaced stops spread evenly between their neighbors.)
	stops[0]!.at ??= 0;
	stops.at(-1)!.at ??= 1;
	for (let i = 1; i < stops.length; i++) {
		if (stops[i]!.at === undefined) {
			let j = i;
			while (stops[j]!.at === undefined) {
				j++;
			}
			const from = stops[i - 1]!.at!;
			const to = stops[j]!.at!;
			for (let k = i; k < j; k++) {
				stops[k]!.at = from + ((to - from) * (k - i + 1)) / (j - i + 1);
			}
		}
		stops[i]!.at = Math.max(stops[i]!.at!, stops[i - 1]!.at!);
	}
	let t = 0.5;
	if (m[2] === "linear") {
		const rad = (angle * Math.PI) / 180;
		const dx = Math.sin(rad);
		const dy = -Math.cos(rad);
		const len = Math.abs(w * dx) + Math.abs(h * dy);
		t = len > 0 ? ((fx - 0.5) * w * dx + (fy - 0.5) * h * dy) / len + 0.5 : 0.5;
	}
	if (t <= stops[0]!.at!) {
		return stops[0]!.c;
	}
	for (let i = 1; i < stops.length; i++) {
		const a = stops[i - 1]!;
		const b = stops[i]!;
		if (t <= b.at!) {
			return b.at! > a.at! ? mix(a.c, b.c, (t - a.at!) / (b.at! - a.at!)) : b.c;
		}
	}
	return stops.at(-1)!.c;
};

// One color over another (its own alpha times `opacity`), as `blend` mixes.
export const over = (
	under: RGBA,
	top: RGBA,
	blend = "normal",
	opacity = 1,
): RGBA => {
	const a = top[3] * opacity;
	if (a <= 0) {
		return under;
	}
	const mixed = (i: number) => {
		const b = under[i]! / 255;
		const s = top[i]! / 255;
		const r =
			blend === "screen"
				? 1 - (1 - b) * (1 - s)
				: blend === "multiply"
					? b * s
					: blend === "overlay"
						? b <= 0.5
							? 2 * b * s
							: 1 - 2 * (1 - b) * (1 - s)
						: s;
		// (What's blended only where something is under it.)
		return (r * under[3] + s * (1 - under[3])) * 255;
	};
	const outA = a + under[3] * (1 - a);
	const ch = (i: number) =>
		outA > 0 ? (mixed(i) * a + under[i]! * under[3] * (1 - a)) / outA : 0;
	return [ch(0), ch(1), ch(2), outA];
};

// A picture's average color over a share of it (x, y, w, h in 0-1).
type Sampled = { data: Uint8ClampedArray; w: number; h: number };
const pictures = new Map<string, Promise<Sampled | undefined>>();
const pictureOf = (src: string) => {
	let p = pictures.get(src);
	if (!p) {
		p = withReadableImage(src, (img) => {
			const size = sourceSize(img);
			const scale = Math.min(1, 256 / Math.max(size.w, size.h, 1));
			const w = Math.max(1, Math.round(size.w * scale));
			const h = Math.max(1, Math.round(size.h * scale));
			const c = document.createElement("canvas");
			c.width = w;
			c.height = h;
			const ctx = c.getContext("2d", { willReadFrequently: true });
			if (!ctx) {
				return undefined;
			}
			ctx.drawImage(img, 0, 0, w, h);
			const data = ctx.getImageData(0, 0, w, h).data;
			letGoOfCanvas(c);
			return { data, w, h };
		}).catch(() => undefined);
		pictures.set(src, p);
	}
	return p;
};
const averageOf = (
	pic: Sampled,
	fx: number,
	fy: number,
	fw: number,
	fh: number,
): RGBA => {
	const x0 = Math.max(0, Math.floor(fx * pic.w));
	const y0 = Math.max(0, Math.floor(fy * pic.h));
	const x1 = Math.min(pic.w, Math.max(x0 + 1, Math.ceil((fx + fw) * pic.w)));
	const y1 = Math.min(pic.h, Math.max(y0 + 1, Math.ceil((fy + fh) * pic.h)));
	let r = 0;
	let g = 0;
	let b = 0;
	let a = 0;
	let n = 0;
	for (let y = y0; y < y1; y++) {
		for (let x = x0; x < x1; x++) {
			const i = (y * pic.w + x) * 4;
			const al = pic.data[i + 3]! / 255;
			r += pic.data[i]! * al;
			g += pic.data[i + 1]! * al;
			b += pic.data[i + 2]! * al;
			a += al;
			n += 1;
		}
	}
	return a > 0 ? [r / a, g / a, b / a, a / Math.max(n, 1)] : [0, 0, 0, 0];
};

// What the logo sits on, from the layers under it: each one whose box takes
// in the logo's middle, laid over the last. Undefined where that's mostly
// see-through (whatever's behind the bug, not known).
export const backdropColor = async (
	b: Backdrop,
	resolve: (css: string) => RGBA | undefined = cssColor,
): Promise<RGBA | undefined> => {
	const cx = b.at.x + b.at.w / 2;
	const cy = b.at.y + b.at.h / 2;
	let acc: RGBA = [0, 0, 0, 0];
	for (const l of b.layers) {
		if (
			l.opacity === 0 ||
			l.w <= 0 ||
			l.h <= 0 ||
			cx < l.x ||
			cx > l.x + l.w ||
			cy < l.y ||
			cy > l.y + l.h
		) {
			continue;
		}
		const fx = (cx - l.x) / l.w;
		const fy = (cy - l.y) / l.h;
		if (l.background) {
			for (const part of splitTop(l.background).reverse()) {
				if (/^url\(/i.test(part)) {
					continue;
				}
				const c = /gradient\(/.test(part)
					? gradientAt(part, fx, fy, l.w, l.h, resolve)
					: resolve(part);
				if (c) {
					acc = over(acc, c, l.blend, l.opacity);
				}
			}
		}
		if (l.image) {
			const pic = await pictureOf(l.image);
			if (pic) {
				const c = averageOf(
					pic,
					(b.at.x - l.x) / l.w,
					(b.at.y - l.y) / l.h,
					b.at.w / l.w,
					b.at.h / l.h,
				);
				acc = over(acc, c, l.blend, l.opacity);
			}
		}
	}
	return acc[3] >= 0.6 ? acc : undefined;
};

// ---- the logo

// A canvas's pixels let go of now, not whenever it is collected: on a
// phone, as long as that can be, each is the page's memory all the while.
const letGoOfCanvas = (c: HTMLCanvasElement) => {
	c.width = 0;
	c.height = 0;
};

// The logo as drawn to look at and to draw its keyline round: at most 512
// across.
const PICTURE_MOST = 512;
const pictureOfLogo = (img: PicSource): HTMLCanvasElement | undefined => {
	const { w: nw, h: nh } = sourceSize(img);
	if (!nw || !nh) {
		return undefined;
	}
	const scale = Math.min(1, PICTURE_MOST / Math.max(nw, nh));
	const picture = document.createElement("canvas");
	picture.width = Math.max(1, Math.round(nw * scale));
	picture.height = Math.max(1, Math.round(nh * scale));
	const pctx = picture.getContext("2d");
	if (!pctx) {
		return undefined;
	}
	pctx.drawImage(img, 0, 0, picture.width, picture.height);
	return picture;
};

type Look = {
	// Its ink's bounds in its picture (see pictureOfLogo), and the room round
	// them. (The picture itself not kept: drawn again for the few that get a
	// keyline - each was a megabyte kept for good, every school on every
	// Daily Schedule looked at, and an iPhone's page ran out of memory.)
	box: { x: number; y: number; w: number; h: number };
	// Brightness of its outer edge's pixels, and of all of it.
	edge: Float32Array;
	body: Float32Array;
};

// Its outer edge: solid pixels next to see-through ones (or the picture's
// side). Pure, for the tests.
export const lookAt = (
	data: Uint8ClampedArray,
	w: number,
	h: number,
): { edge: Float32Array; body: Float32Array } => {
	const edge: number[] = [];
	const body: number[] = [];
	const alpha = (x: number, y: number) =>
		x < 0 || y < 0 || x >= w || y >= h ? 0 : data[(y * w + x) * 4 + 3]!;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const i = (y * w + x) * 4;
			if (data[i + 3]! < 153) {
				continue;
			}
			const l = luminance([data[i]!, data[i + 1]!, data[i + 2]!]);
			body.push(l);
			let open = false;
			for (let dy = -1; dy <= 1 && !open; dy++) {
				for (let dx = -1; dx <= 1; dx++) {
					if (alpha(x + dx, y + dy) < 77) {
						open = true;
						break;
					}
				}
			}
			if (open) {
				edge.push(l);
			}
		}
	}
	return { edge: Float32Array.from(edge), body: Float32Array.from(body) };
};

// Its edge lost on `bg` (most of it nearly as bright), and too little of
// the rest standing out to show its shape.
export const EDGE_LOST = 2.2;
export const STANDS_OUT = 2.5;
export const ENOUGH_SHOWN = 0.45;
export const needsKeyline = (
	look: { edge: Float32Array; body: Float32Array },
	bg: readonly number[],
): boolean => {
	if (look.edge.length === 0 || look.body.length === 0) {
		return false;
	}
	const lb = luminance(bg);
	const edge = Array.from(look.edge, (l) => contrast(l, lb)).sort(
		(a, b) => a - b,
	);
	const middle = edge[Math.floor(edge.length / 2)]!;
	if (middle >= EDGE_LOST) {
		return false;
	}
	let shown = 0;
	for (const l of look.body) {
		if (contrast(l, lb) >= STANDS_OUT) {
			shown += 1;
		}
	}
	return shown / look.body.length < ENOUGH_SHOWN;
};

// White on a dark or bright color, near-black on a light one.
export const keylineColor = (bg: readonly number[]) =>
	contrast(1, luminance(bg)) >= 2.2 ? "#ffffff" : "#111111";

// (The last few looked at kept: each logo's answer on each color is kept
// anyway - see `done` - so one is looked at again only on a new color.)
const LOOKS_KEPT = 64;
const looks = new Map<string, Promise<Look | undefined>>();
const lookOf = (url: string) => {
	let p = looks.get(url);
	if (p) {
		looks.delete(url);
		looks.set(url, p);
	}
	if (!p) {
		p = withReadableImage(url, (img): Look | undefined => {
			const picture = pictureOfLogo(img);
			if (!picture) {
				return undefined;
			}
			// (Looked at small: 160 across.)
			const s = Math.min(1, 160 / Math.max(picture.width, picture.height));
			const w = Math.max(1, Math.round(picture.width * s));
			const h = Math.max(1, Math.round(picture.height * s));
			const small = document.createElement("canvas");
			small.width = w;
			small.height = h;
			const sctx = small.getContext("2d", { willReadFrequently: true });
			if (!sctx) {
				letGoOfCanvas(picture);
				return undefined;
			}
			sctx.drawImage(picture, 0, 0, w, h);
			const data = sctx.getImageData(0, 0, w, h).data;
			letGoOfCanvas(picture);
			letGoOfCanvas(small);
			let x0 = w;
			let y0 = h;
			let x1 = -1;
			let y1 = -1;
			for (let y = 0; y < h; y++) {
				for (let x = 0; x < w; x++) {
					if (data[(y * w + x) * 4 + 3]! > 8) {
						x0 = Math.min(x0, x);
						y0 = Math.min(y0, y);
						x1 = Math.max(x1, x);
						y1 = Math.max(y1, y);
					}
				}
			}
			if (x1 < 0) {
				return undefined;
			}
			const { edge, body } = lookAt(data, w, h);
			return {
				box: {
					x: x0 / s,
					y: y0 / s,
					w: (x1 + 1 - x0) / s,
					h: (y1 + 1 - y0) / s,
				},
				edge,
				body,
			};
		}).catch(() => undefined);
		looks.set(url, p);
		while (looks.size > LOOKS_KEPT) {
			looks.delete(looks.keys().next().value!);
		}
	}
	return p;
};

// Its keyline's width, a share of the logo's longer side (TV's: thin).
const KEYLINE = 0.03;

const keylined = async (
	url: string,
	look: Look,
	color: string,
): Promise<string | undefined> => {
	// (Its picture drawn again, as it was looked at.)
	const picture = await withReadableImage(url, pictureOfLogo);
	if (!picture) {
		return undefined;
	}
	try {
		return await keylinedFrom(picture, look, color);
	} finally {
		letGoOfCanvas(picture);
	}
};
const keylinedFrom = async (
	picture: HTMLCanvasElement,
	look: Look,
	color: string,
): Promise<string | undefined> => {
	const { box } = look;
	const r = Math.max(1, Math.round(KEYLINE * Math.max(box.w, box.h)));
	// (Room for it, only where the picture hasn't room round its ink.)
	const padL = Math.max(0, Math.ceil(r + 1 - box.x));
	const padT = Math.max(0, Math.ceil(r + 1 - box.y));
	const padR = Math.max(0, Math.ceil(r + 1 - (picture.width - box.x - box.w)));
	const padB = Math.max(0, Math.ceil(r + 1 - (picture.height - box.y - box.h)));
	const w = picture.width + padL + padR;
	const h = picture.height + padT + padB;
	const line = document.createElement("canvas");
	line.width = w;
	line.height = h;
	const lctx = line.getContext("2d");
	const out = document.createElement("canvas");
	out.width = w;
	out.height = h;
	const octx = out.getContext("2d");
	if (!lctx || !octx) {
		letGoOfCanvas(line);
		letGoOfCanvas(out);
		return undefined;
	}
	// (Its shape grown by r all round - drawn at each step round a circle,
	// and half as far, so no gap shows - then filled with the color.)
	const STEPS = 32;
	for (const reach of [r, r / 2]) {
		for (let k = 0; k < STEPS; k++) {
			const a = (2 * Math.PI * k) / STEPS;
			lctx.drawImage(
				picture,
				padL + Math.cos(a) * reach,
				padT + Math.sin(a) * reach,
			);
		}
	}
	lctx.globalCompositeOperation = "source-in";
	lctx.fillStyle = color;
	lctx.fillRect(0, 0, w, h);
	octx.drawImage(line, 0, 0);
	octx.drawImage(picture, padL, padT);
	letGoOfCanvas(line);
	const blob = await new Promise<Blob | null>((resolve) => {
		out.toBlob(resolve, "image/png");
	});
	letGoOfCanvas(out);
	return blob ? URL.createObjectURL(blob) : undefined;
};

const rgbKey = (c: readonly number[]) =>
	`${Math.round(c[0]!)},${Math.round(c[1]!)},${Math.round(c[2]!)}`;

const done = new Map<string, string>();
const going = new Map<string, Promise<string>>();

// The logo to show on `bg` (a color, or the layers it sits on): itself, or
// its copy with a keyline round it.
export const logoOnColor = (
	url: string,
	bg: string | RGBA | Backdrop,
): Promise<string> => {
	const bgKey =
		typeof bg === "string"
			? bg
			: Array.isArray(bg)
				? rgbKey(bg)
				: JSON.stringify(bg);
	const key = `${url}\n${bgKey}`;
	const known = done.get(key);
	if (known !== undefined) {
		return Promise.resolve(known);
	}
	let p = going.get(key);
	if (!p) {
		p = (async () => {
			const color =
				typeof bg === "string"
					? cssColor(bg)
					: Array.isArray(bg)
						? bg
						: await backdropColor(bg);
			if (!color || color[3] < 0.6) {
				return url;
			}
			const look = await lookOf(url);
			if (!look || !needsKeyline(look, color)) {
				return url;
			}
			const line = keylineColor(color);
			// (One copy per logo and keyline color, whatever it's on.)
			const lineKey = `${url}\n=${line}`;
			let made = done.get(lineKey);
			if (made === undefined) {
				made = (await keylined(url, look, line)) ?? url;
				done.set(lineKey, made);
			}
			return made;
		})().catch(() => url);
		p.then((src) => {
			done.set(key, src);
			going.delete(key);
		});
		going.set(key, p);
	}
	return p;
};

// Already known, without waiting (or undefined).
export const logoOnColorNow = (
	url: string,
	bg: string | RGBA | Backdrop,
): string | undefined => {
	const bgKey =
		typeof bg === "string"
			? bg
			: Array.isArray(bg)
				? rgbKey(bg)
				: JSON.stringify(bg);
	return done.get(`${url}\n${bgKey}`);
};

// For a component: the logo to show on `bg` - itself till its look is known.
export const useLogoOnColor = (
	url: string | undefined,
	bg: string | RGBA | Backdrop | undefined,
): string | undefined => {
	const bgKey =
		bg === undefined
			? ""
			: typeof bg === "string"
				? bg
				: Array.isArray(bg)
					? rgbKey(bg)
					: JSON.stringify(bg);
	const [shown, setShown] = useState<
		{ key: string; src: string } | undefined
	>();
	const key = `${url}\n${bgKey}`;
	useEffect(() => {
		if (!url || bg === undefined) {
			return;
		}
		let live = true;
		void logoOnColor(url, bg).then((src) => {
			if (live) {
				setShown({ key, src });
			}
		});
		return () => {
			live = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [key]);
	if (!url || bg === undefined) {
		return url;
	}
	if (shown?.key === key) {
		return shown.src;
	}
	return logoOnColorNow(url, bg) ?? url;
};

// What a score bug's (or lead-in bar's) piece `i` sits on: the bug's own
// ground and picture, then each box and picture before it, team colors
// written in by `color`.
type PieceLike = {
	show: string;
	x: number;
	y: number;
	w: number;
	h: number;
	background?: string;
	image?: string;
	blend?: string;
	opacity?: number;
};
export const backdropOfPiece = (
	bug: { width: number; height: number; background?: string; image?: string },
	pieces: readonly PieceLike[],
	i: number,
	color: (c: string | undefined) => string | undefined,
): Backdrop => {
	const layers: BackdropLayer[] = [];
	const ground = color(bug.background);
	if (ground || bug.image) {
		layers.push({
			x: 0,
			y: 0,
			w: bug.width,
			h: bug.height,
			...(ground ? { background: ground } : {}),
			...(bug.image ? { image: bug.image } : {}),
		});
	}
	for (const p of pieces.slice(0, i)) {
		if (p.show !== "box" && p.show !== "image") {
			continue;
		}
		const background = p.show === "box" ? color(p.background) : undefined;
		const image = p.show === "image" ? p.image : undefined;
		if (!background && !image) {
			continue;
		}
		layers.push({
			x: p.x,
			y: p.y,
			w: p.w,
			h: p.h,
			...(background ? { background } : {}),
			...(image ? { image } : {}),
			...(p.blend ? { blend: p.blend } : {}),
			...(p.opacity !== undefined ? { opacity: p.opacity } : {}),
		});
	}
	const p = pieces[i]!;
	return { layers, at: { x: p.x, y: p.y, w: p.w, h: p.h } };
};
