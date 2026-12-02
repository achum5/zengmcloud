import { FAN_MODELS, FAN_PARTS } from "./bowlFanModels.ts";
import { KEEP_MS, letGoOf, unusedFor } from "./letGo.ts";

// THE CROWD'S PEOPLE RENDERED IN BLENDER (tools/court3d-arena/fans.py), ON
// THE PAGE: who of them a fan is, and - for what draws people as pictures
// (the seats on the floor: arena.ts courtsideFor) - a picture of one of
// them in his own colors, made from a sheet of them: for each pixel, how
// much of it is him, and each part of him (FAN_PARTS) its share of it times
// the light on it there. (The bowl's crowd is drawn from its sheet on the
// graphics card: bowlGl.ts.)

// Who he is among them: a boy or not, a woman or not (her hair long, or
// up), in his team's jersey, a jacket (a quarter-zip), a suit or a shirt, a
// cap or not - as near as there is.
export type FanWho = {
	kid: boolean;
	female: boolean;
	outfit: "tee" | "jersey" | "zip" | "suit";
	cap: boolean;
};
const womanHair = (hair: string) => hair === "long" || hair === "bun";
export const fanModelOf = (who: FanWho, r: number): number => {
	type Model = (typeof FAN_MODELS)[number];
	const wear = (m: Model) =>
		who.outfit === "jersey"
			? m.outfit === "jersey" || m.outfit === "jerseyTee"
			: m.outfit === who.outfit;
	const kid = (m: Model) => (m.build === "kid") === who.kid;
	const tries: ((m: Model) => boolean)[] = [
		(m) =>
			kid(m) &&
			wear(m) &&
			m.cap === who.cap &&
			womanHair(m.hair) === who.female,
		(m) => kid(m) && wear(m) && womanHair(m.hair) === who.female,
		(m) => kid(m) && wear(m),
		kid,
		() => true,
	];
	for (const ok of tries) {
		const some = FAN_MODELS.flatMap((m, i) => (ok(m) ? [i] : []));
		if (some.length > 0) {
			return some[Math.floor(r * some.length) % some.length]!;
		}
	}
	return 0;
};
// His hair (dark most of all), his shoes.
export const FAN_HAIRS = [
	"#16120f",
	"#16120f",
	"#1f1712",
	"#2b1f16",
	"#3d2b1c",
	"#5a4029",
	"#7a5a3a",
	"#a8834f",
	"#6e6a66",
];
export const FAN_SHOES = [
	"#ececec",
	"#ececec",
	"#1b1c20",
	"#1b1c20",
	"#5a5f69",
];
// (Light hair on more of the women; grey on none of the boys.)
export const fanHair = (r: number, female: boolean, kid: boolean) =>
	FAN_HAIRS[
		Math.min(
			FAN_HAIRS.length - (kid ? 2 : 1),
			Math.floor((female ? 0.25 + r * 0.75 : r) * FAN_HAIRS.length),
		)
	]!;

// The light on them as rendered, its shadows softened: lit as much from all
// round as people in a building are, not from the one side Blender lit
// them from (see bowlGl.ts FAN3D_FRAG - the same).
export const FAN_SOFT = 0.75;

// (The painted people, not these - to set the two side by side:
// localStorage court3dFans "painted", looked at once a second.)
let paintedSeen = -Infinity;
let painted = false;
export const paintedFansAsked = () => {
	const now = performance.now();
	if (now - paintedSeen > 1000) {
		paintedSeen = now;
		try {
			painted = localStorage.getItem("court3dFans") === "painted";
		} catch {
			painted = false;
		}
	}
	return painted;
};

export type FanSheet = {
	readonly size: readonly [number, number];
	readonly version: string;
	readonly gap: number;
	readonly px: number;
	readonly under: number;
	readonly shadeMax: number;
	readonly cells: readonly {
		readonly cell: string;
		readonly x: number;
		readonly top: number;
		readonly wPx: number;
		readonly hPx: number;
		readonly cols: number;
		readonly w: number;
		readonly h: number;
	}[];
};

// A sheet's pictures, asked for once a game (by its name: public/img/arena/
// <name>-0.png .. -2.png) - their numbers read the first time they are in,
// each time they are wanted (not kept: they are big, and wanted once a
// game). The pictures themselves let go of a while after they were last
// asked for or read (see letGo.ts) - asked for again by what is put up
// next.
const sheetImgs = new Map<string, HTMLImageElement[]>();
const sheetUsed = new Map<string, () => void>();
const usedNow = (name: string) => {
	let used = sheetUsed.get(name);
	if (!used) {
		used = unusedFor(KEEP_MS, () => {
			for (const img of sheetImgs.get(name) ?? []) {
				letGoOf(img);
			}
			sheetImgs.delete(name);
		});
		sheetUsed.set(name, used);
	}
	used();
};
const sheetLoaded = (imgs: HTMLImageElement[] | undefined, sheet: FanSheet) => {
	const [w, h] = sheet.size;
	return !!imgs?.every(
		(img) => img.complete && img.naturalWidth === w && img.naturalHeight === h,
	);
};
export const sheetAsked = (name: string, sheet: FanSheet) => {
	if (typeof Image === "undefined") {
		return;
	}
	usedNow(name);
	if (sheetImgs.has(name)) {
		return;
	}
	sheetImgs.set(
		name,
		[0, 1, 2].map((k) => {
			const img = new Image();
			img.src = `/img/arena/${name}-${k}.png?v=${sheet.version}`;
			return img;
		}),
	);
};
export type SheetPixels = { w: number; layers: Uint8ClampedArray[] };
export const sheetPixels = (
	name: string,
	sheet: FanSheet,
): SheetPixels | undefined => {
	sheetAsked(name, sheet);
	const imgs = sheetImgs.get(name);
	const [w, h] = sheet.size;
	if (!imgs || !sheetLoaded(imgs, sheet)) {
		return undefined;
	}
	const c = document.createElement("canvas");
	c.width = w;
	c.height = h;
	const g = c.getContext("2d", { willReadFrequently: true });
	if (!g) {
		return undefined;
	}
	return {
		w,
		layers: imgs.map((img) => {
			g.clearRect(0, 0, w, h);
			g.drawImage(img, 0, 0);
			return g.getImageData(0, 0, w, h).data;
		}),
	};
};

// Whether all a sheet's pictures are in. (Not asking for them: asked for
// by what is put up that wants them, not by each look to see if they are
// in - let go of, they stay so till then.)
export const sheetIn = (name: string, sheet: FanSheet): boolean =>
	sheetLoaded(sheetImgs.get(name), sheet);
// The same numbers as sheetPixels, a little at a time (see slices.ts):
// each picture made ready off the page's own thread first, where it can
// be, then read a band of its rows at a time.
const SHEET_BAND = 256;
export function* sheetPixelSteps(
	name: string,
	sheet: FanSheet,
): Generator<unknown, SheetPixels | undefined, void> {
	sheetAsked(name, sheet);
	const imgs = sheetIn(name, sheet) ? sheetImgs.get(name) : undefined;
	if (!imgs) {
		return undefined;
	}
	yield Promise.all(imgs.map((img) => img.decode().catch(() => undefined)));
	const [w, h] = sheet.size;
	const c = document.createElement("canvas");
	c.width = w;
	c.height = h;
	const g = c.getContext("2d", { willReadFrequently: true });
	if (!g) {
		return undefined;
	}
	// (Still the ones there are, and in - not let go of meanwhile.)
	const still = () => {
		usedNow(name);
		return sheetImgs.get(name) === imgs && sheetLoaded(imgs, sheet);
	};
	const layers: Uint8ClampedArray[] = [];
	for (const img of imgs) {
		if (!still()) {
			return undefined;
		}
		g.clearRect(0, 0, w, h);
		g.drawImage(img, 0, 0);
		yield;
		const layer = new Uint8ClampedArray(w * h * 4);
		for (let y = 0; y < h; y += SHEET_BAND) {
			layer.set(
				g.getImageData(0, y, w, Math.min(SHEET_BAND, h - y)).data,
				y * w * 4,
			);
			yield;
		}
		layers.push(layer);
	}
	return { w, layers };
}

const toLinear = (hex: string): [number, number, number] => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	const n = m ? Number.parseInt(m[1]!, 16) : 0x808080;
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255].map((v) => {
		const c = v / 255;
		return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
	}) as [number, number, number];
};
// (Light back to sRGB, a table of it.)
const SRGB_N = 4096;
let srgbTable: Uint8ClampedArray | undefined;
const srgb = (v: number) => {
	srgbTable ??= Uint8ClampedArray.from({ length: SRGB_N + 1 }, (_, i) => {
		const c = i / SRGB_N;
		return Math.round(
			255 * (c <= 0.0031308 ? c * 12.92 : 1.055 * c ** (1 / 2.4) - 0.055),
		);
	});
	return srgbTable[Math.round(Math.min(1, Math.max(0, v)) * SRGB_N)]!;
};

// One of them (model, in its cell of the sheet) in his own colors (a color
// for each of FAN_PARTS), this bright: his picture, as big as his cell's.
export const fanPicture = (
	px: SheetPixels,
	sheet: FanSheet,
	cellName: string,
	model: number,
	colors: Record<(typeof FAN_PARTS)[number], string>,
	light: number,
): ImageData | undefined => {
	const cell = sheet.cells.find((c) => c.cell === cellName);
	if (!cell || typeof ImageData === "undefined") {
		return undefined;
	}
	const { wPx, hPx, cols } = cell;
	const x0 = cell.x + (model % cols) * (wPx + sheet.gap);
	const y0 = cell.top + Math.floor(model / cols) * (hPx + sheet.gap);
	const lin = FAN_PARTS.map((p) => toLinear(colors[p]));
	const [L0, L1, L2] = px.layers as [
		Uint8ClampedArray,
		Uint8ClampedArray,
		Uint8ClampedArray,
	];
	const out = new ImageData(wPx, hPx);
	const o = out.data;
	const ch = new Float32Array(FAN_PARTS.length);
	for (let y = 0; y < hPx; y++) {
		for (let x = 0; x < wPx; x++) {
			const i = ((y0 + y) * px.w + x0 + x) * 4;
			const a = L0[i]!;
			if (a === 0) {
				continue;
			}
			ch[0] = L0[i + 1]!;
			ch[1] = L0[i + 2]!;
			ch[2] = L1[i]!;
			ch[3] = L1[i + 1]!;
			ch[4] = L1[i + 2]!;
			ch[5] = L2[i]!;
			ch[6] = L2[i + 1]!;
			ch[7] = L2[i + 2]!;
			const k = sheet.shadeMax / a;
			let l = 0;
			for (let p = 0; p < ch.length; p++) {
				l += ch[p]!;
			}
			l = Math.max(l * k, 1e-4);
			const gain = k * (l ** FAN_SOFT / l) * light;
			let r = 0;
			let gr = 0;
			let b = 0;
			for (let p = 0; p < ch.length; p++) {
				const c = lin[p]!;
				r += c[0] * ch[p]!;
				gr += c[1] * ch[p]!;
				b += c[2] * ch[p]!;
			}
			const j = (y * wPx + x) * 4;
			o[j] = srgb(r * gain);
			o[j + 1] = srgb(gr * gain);
			o[j + 2] = srgb(b * gain);
			o[j + 3] = a;
		}
	}
	return out;
};
