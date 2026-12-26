import { useEffect, useState } from "react";
import { sourceSize } from "../views/LiveGame/court3d/canvases.ts";
import { withReadableImage } from "../views/LiveGame/court3d/readableImage.ts";
import { cssColor } from "./logoOnColor.ts";

// A LOGO (OR ANY PICTURE) DRAWN IN ONE INK, as the broadcasts' graphics
// packages draw a team's mark on their own panels - not in its own colors:
// - "flat": its shape alone, all in the ink (a network's mark in white on
//   a card);
// - "tone": its shading kept, in shades of the ink - its dark parts darker,
//   its light parts lighter (a mark pressed into a team-colored card);
// - "lines": its drawing alone - where one of its colors meets another, or
//   its edge, and its darkest parts - in the ink, the rest left out (a
//   team's mark drawn as line art across its own panel).
// - "edges": those lines without what is dark filled in - tubes of light
//   bent round its shape.
// Made once for each picture and ink (a picture of its own, kept for the
// visit); a picture that can't be read back is shown as it is.

export type InkAs = "flat" | "tone" | "lines" | "edges";

// (Px: the longer side it is made at.)
const MOST = 640;
// Lines: how wide, a share of its longer side, when nothing says.
export const INK_LINE = 0.02;
// Lines: two pixels this far apart (in color and in how solid they are, of
// 255) are either side of one of its lines; a pixel this dark (its
// luminance), and solid, is ink all over.
const EDGE_STEP = 2;
const EDGE_DIFF = 84;
const DARK = 0.05;

const lin = (c: number) => {
	const s = c / 255;
	return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
};

// The picture's pixels (RGBA, w x h) in the ink `rgb`. Pure, for the tests.
export const inkPixels = (
	src: Uint8ClampedArray,
	w: number,
	h: number,
	rgb: readonly [number, number, number],
	as: InkAs,
	line = INK_LINE,
): Uint8ClampedArray => {
	const out = new Uint8ClampedArray(w * h * 4);
	const [ir, ig, ib] = rgb;
	if (as !== "lines" && as !== "edges") {
		for (let i = 0; i < w * h; i++) {
			const o = i * 4;
			const a = src[o + 3]!;
			if (a === 0) {
				continue;
			}
			let r = ir;
			let g = ig;
			let b = ib;
			if (as === "tone") {
				// (-1, its darkest, to 1, its lightest.)
				const f =
					((0.299 * src[o]! + 0.587 * src[o + 1]! + 0.114 * src[o + 2]!) /
						255) *
						2 -
					1;
				const shade = (c: number) =>
					f < 0 ? c * (1 + 0.72 * f) : c + (255 - c) * 0.72 * f;
				r = shade(ir);
				g = shade(ig);
				b = shade(ib);
			}
			out[o] = r;
			out[o + 1] = g;
			out[o + 2] = b;
			out[o + 3] = a;
		}
		return out;
	}

	// Where its lines run: a pixel unlike the one two over or two down (its
	// colors weighed by how solid it is), or dark and solid.
	const mark = new Uint8Array(w * h);
	const at = (x: number, y: number, c: number) => {
		const o = (y * w + x) * 4;
		return c === 3 ? src[o + 3]! : (src[o + c]! * src[o + 3]!) / 255;
	};
	const apart = (x0: number, y0: number, x1: number, y1: number) => {
		for (let c = 0; c < 4; c++) {
			if (Math.abs(at(x0, y0, c) - at(x1, y1, c)) > EDGE_DIFF) {
				return true;
			}
		}
		return false;
	};
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const o = (y * w + x) * 4;
			const solid = src[o + 3]! > 128;
			if (
				(as === "lines" &&
					solid &&
					0.2126 * lin(src[o]!) +
						0.7152 * lin(src[o + 1]!) +
						0.0722 * lin(src[o + 2]!) <
						DARK) ||
				(x + EDGE_STEP < w && apart(x, y, x + EDGE_STEP, y)) ||
				(y + EDGE_STEP < h && apart(x, y, x, y + EDGE_STEP))
			) {
				// (Between the two.)
				const mx = x + (x + EDGE_STEP < w ? 1 : 0);
				mark[y * w + mx] = 1;
				if (solid) {
					mark[y * w + x] = 1;
				}
			}
		}
	}
	// Each marked pixel inked round as a dot as wide as a line, its rim
	// soft.
	const r = Math.max(0.75, (line * Math.max(w, h)) / 2);
	const reach = Math.ceil(r + 0.5);
	const cover = new Float32Array(w * h);
	const dot: [number, number, number][] = [];
	for (let dy = -reach; dy <= reach; dy++) {
		for (let dx = -reach; dx <= reach; dx++) {
			const a = Math.min(1, Math.max(0, r + 0.5 - Math.hypot(dx, dy)));
			if (a > 0) {
				dot.push([dx, dy, a]);
			}
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			if (!mark[y * w + x]) {
				continue;
			}
			for (const [dx, dy, a] of dot) {
				const px = x + dx;
				const py = y + dy;
				if (px < 0 || py < 0 || px >= w || py >= h) {
					continue;
				}
				const k = py * w + px;
				if (a > cover[k]!) {
					cover[k] = a;
				}
			}
		}
	}
	for (let i = 0; i < w * h; i++) {
		const a = cover[i]!;
		if (a > 0) {
			out[i * 4] = ir;
			out[i * 4 + 1] = ig;
			out[i * 4 + 2] = ib;
			out[i * 4 + 3] = Math.round(a * 255);
		}
	}
	return out;
};

const made = new Map<string, string>();
const going = new Map<string, Promise<string>>();

const inked = async (
	url: string,
	rgb: readonly [number, number, number],
	as: InkAs,
	line: number,
): Promise<string | undefined> => {
	const pixels = await withReadableImage(url, (img) => {
		const size = sourceSize(img);
		if (!size.w || !size.h) {
			return undefined;
		}
		const scale = Math.min(1, MOST / Math.max(size.w, size.h));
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
		c.width = 0;
		c.height = 0;
		return { data, w, h };
	});
	if (!pixels) {
		return undefined;
	}
	const { w, h } = pixels;
	const out = inkPixels(pixels.data, w, h, rgb, as, line);
	const c = document.createElement("canvas");
	c.width = w;
	c.height = h;
	const ctx = c.getContext("2d");
	if (!ctx) {
		return undefined;
	}
	ctx.putImageData(new ImageData(out, w, h), 0, 0);
	const blob = await new Promise<Blob | null>((resolve) => {
		c.toBlob(resolve, "image/png");
	});
	c.width = 0;
	c.height = 0;
	return blob ? URL.createObjectURL(blob) : undefined;
};

// The picture at `url` in `ink` (any CSS color): its copy so drawn, or
// itself if it can't be.
export const inkedPicture = (
	url: string,
	ink: string,
	as: InkAs = "flat",
	line = INK_LINE,
): Promise<string> => {
	const key = `${url}\n${ink}\n${as}\n${line}`;
	const known = made.get(key);
	if (known !== undefined) {
		return Promise.resolve(known);
	}
	let p = going.get(key);
	if (!p) {
		p = (async () => {
			const c = cssColor(ink);
			if (!c) {
				return url;
			}
			return (await inked(url, [c[0], c[1], c[2]], as, line)) ?? url;
		})().catch(() => url);
		void p.then((src) => {
			made.set(key, src);
			going.delete(key);
		});
		going.set(key, p);
	}
	return p;
};

// For a component: the picture in its ink - nothing till it's made (never
// its own colors first, then the ink).
export const useInkedPicture = (
	url: string | undefined,
	ink: string | undefined,
	as: InkAs | undefined,
	line: number | undefined,
): string | undefined => {
	const key =
		url && ink ? `${url}\n${ink}\n${as ?? "flat"}\n${line ?? INK_LINE}` : "";
	const [shown, setShown] = useState<{ key: string; src: string }>();
	useEffect(() => {
		if (!url || !ink) {
			return;
		}
		let live = true;
		void inkedPicture(url, ink, as, line).then((src) => {
			if (live) {
				setShown({ key, src });
			}
		});
		return () => {
			live = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [key]);
	if (!url || !ink) {
		return url;
	}
	return shown?.key === key ? shown.src : made.get(key);
};
