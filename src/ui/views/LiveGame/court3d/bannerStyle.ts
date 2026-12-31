import { type PicCanvas, type PicPen, makeCanvas, pen2d } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import {
	BANNER_FONTS,
	BANNER_SHAPES,
	bannerOrder,
	bannerOutline,
	type BannerFont,
	type BannerKind,
	type BannerRow,
	type BannerSet,
	type BannerShape,
	type BannerStyle,
} from "../../../../common/realBanners.ts";
import type { ArenaLooks, BannerHonor } from "../../../../common/types.ts";
import { teamColor, type ArenaTeam } from "./arena.ts";
import { inkOn, luminance } from "./boardArt.ts";
import { lettersWith, pictureFontsIn } from "./pictureFonts.ts";

// A TEAM'S BANNERS IN ITS OWN STYLE (see common/realBanners.ts), painted:
// each of them - its shape, and how to paint its face, `px` px to a unit,
// (0, 0) its top left corner - in the order they hang. What they say is the
// league's (see takeArenaLooks): its titles, conference and division titles
// and the numbers it has retired.

export type BannerFace = {
	mount?: { x: number; y: number; z: number; yaw: number };
	rise?: number;
	shape: BannerShape;
	// Its size, of its shape's.
	scale: number;
	// The color of its back.
	back: string;
	paint: (ctx: PicPen, px: number) => void;
	// A retired number's, not a title's.
	number?: boolean;
};

// One thing a banner hangs for: a title (of whatever kind) or a number.
type Item = {
	season: number;
	roster?: string[];
	colors?: readonly string[];
	imgURL?: string;
	words: Record<string, string>;
};

const two = (y: number) => String(((y % 100) + 100) % 100).padStart(2, "0");
const seasonText = (y: number) => `${y - 1}-${two(y)}`;

const honorItem = (h: BannerHonor, home: ArenaTeam | undefined): Item => ({
	season: h.season,
	...(h.colors ? { colors: h.colors } : {}),
	...(h.imgURL ? { imgURL: h.imgURL } : {}),
	...(h.roster ? { roster: h.roster } : {}),
	words: {
		year: String(h.season),
		yearFrom: String(h.season - 1),
		yearFromShort: two(h.season - 1),
		yearShort: two(h.season),
		season: seasonText(h.season),
		seasonShort: `${two(h.season - 1)}-${two(h.season)}`,
		seasonLong: `${h.season - 1}-${h.season}`,
		region: h.region ?? home?.region ?? "",
		team: h.name ?? home?.name ?? "",
		abbrev: h.abbrev ?? home?.abbrev ?? "",
		conf: h.conf ?? "",
		div: h.div ?? "",
	},
});

const retiredItem = (
	r: ArenaLooks["retired"][number],
	home: ArenaTeam | undefined,
): Item => {
	const last = r.last ?? r.name ?? r.text ?? "";
	const first = r.first ?? "";
	const tenure = r.tenure;
	return {
		season: r.season ?? 0,
		...(r.colors ? { colors: r.colors } : {}),
		...(r.imgURL ? { imgURL: r.imgURL } : {}),
		words: {
			year: r.season === undefined ? "" : String(r.season),
			season: r.season === undefined ? "" : seasonText(r.season),
			seasonShort:
				r.season === undefined ? "" : `${two(r.season - 1)}-${two(r.season)}`,
			seasonLong: r.season === undefined ? "" : `${r.season - 1}-${r.season}`,
			region: r.region ?? home?.region ?? "",
			team: r.team ?? home?.name ?? "",
			abbrev: home?.abbrev ?? "",
			number: r.number,
			name: first ? `${first} ${last}` : last,
			first,
			last,
			text: r.text ?? "",
			tenure: tenure ? `${tenure[0] - 1}-${tenure[1]}` : "",
			tenureShort: tenure ? `${tenure[0] - 1}-${two(tenure[1])}` : "",
			hof: r.hof ? "Hall of Fame" : "",
		},
	};
};

// What a text says, filled in for a banner's items (the first's, and every
// one's for {years}, {seasons}, {count}).
// (A list is joined by `join`, a line broken every `perLine`.)
const list = (words: string[], join = "  ", perLine?: number) =>
	perLine
		? words
				.map((w, k) =>
					k === words.length - 1
						? w
						: (k + 1) % perLine === 0
							? `${w}${join.trimEnd()}\n`
							: w + join,
				)
				.join("")
		: words.join(join);
const fill = (
	text: string,
	items: Item[],
	own: Item | undefined,
	how?: { join?: string; perLine?: number },
) =>
	text.replaceAll(/{(\w+)}/g, (all, key: string) => {
		if (key === "years" || key === "seasons") {
			return list(
				items.map((it) => it.words[key === "years" ? "year" : "season"]!),
				how?.join,
				how?.perLine,
			);
		}
		if (key === "count") {
			return String(items.length);
		}
		const w = (own ?? items[0])?.words[key];
		return w ?? all;
	});

// ---- the fonts ---------------------------------------------------------------

const fontsOf = (rows: BannerRow[], out: Set<BannerFont>) => {
	for (const r of rows) {
		if ((r.t === "text" || r.t === "names") && r.font) {
			out.add(r.font);
		} else if (r.t === "each") {
			fontsOf(r.rows, out);
		}
	}
};

// THE LEAGUE'S TROPHY (Real Team Info's, see leagueTrophy in the worker),
// where a banner has one: its picture goes in with the logos, under this.
export const LEAGUE_TROPHY = "league:trophy";
const hasTrophy = (rows: BannerRow[]): boolean =>
	rows.some((r) => r.t === "trophy" || (r.t === "each" && hasTrophy(r.rows)));
// Whether a set of banners shows the trophy.
export const bannersWantTrophy = (set: BannerSet | undefined) =>
	!!set && bannerOrder(set).some((kind) => hasTrophy(set[kind]!.rows));
// The fonts a style letters in, loaded (a font that won't load: the next
// one the browser has).
export const loadBannerFonts = async (set: BannerSet | undefined) => {
	if (!set) {
		return;
	}
	const want = new Set<BannerFont>();
	for (const kind of bannerOrder(set)) {
		fontsOf(set[kind]!.rows, want);
	}
	await pictureFontsIn([...want].map((f) => BANNER_FONTS[f]));
};

// The logos a set of banners shows.
export const bannerLogoURLs = (
	looks: ArenaLooks | undefined,
	nowURL: string | undefined,
): string[] => {
	if (!looks?.bannerStyle) {
		return [];
	}
	return [
		...(looks.honors ?? []).map((h) => h.imgURL),
		...looks.retired.map((r) => r.imgURL),
		nowURL,
	].filter((u): u is string => u !== undefined);
};

// ---- painting -----------------------------------------------------------------

const outlinePath = (ctx: PicPen | Path2D, shape: BannerShape, px: number) => {
	if (!(ctx instanceof Path2D)) {
		ctx.beginPath();
	}
	bannerOutline(shape).forEach(([x, y], k) => {
		if (k === 0) {
			ctx.moveTo(x * px, y * px);
		} else {
			ctx.lineTo(x * px, y * px);
		}
	});
	ctx.closePath();
};

// (The box round a banner's outline, `px` px to its unit.)
const outlineBox = (shape: BannerShape, px: number) => {
	const pts = bannerOutline(shape);
	const xs = pts.map(([x]) => x * px);
	const ys = pts.map(([, y]) => y * px);
	const x = Math.min(...xs);
	const y = Math.min(...ys);
	return { x, y, w: Math.max(...xs) - x, h: Math.max(...ys) - y };
};

const star = (ctx: PicPen, cx: number, cy: number, r: number) => {
	ctx.beginPath();
	for (let k = 0; k < 10; k++) {
		const a = -Math.PI / 2 + (k * Math.PI) / 5;
		const rr = k % 2 === 0 ? r : r * 0.42;
		ctx.lineTo(cx + rr * Math.cos(a), cy + rr * Math.sin(a));
	}
	ctx.closePath();
	ctx.fill();
};

// A championship trophy, `h` px tall, its top middle at (cx, top): the
// league's own if it has one, or a ball on a tall cup, on a base, in gold.
const trophy = (
	ctx: PicPen,
	cx: number,
	top: number,
	h: number,
	own: PicCanvas | undefined,
) => {
	if (own) {
		const w = (own.width / own.height) * h;
		ctx.drawImage(own, cx - w / 2, top, w, h);
		return;
	}
	const g = ctx.createLinearGradient(cx - h * 0.2, 0, cx + h * 0.2, 0);
	g.addColorStop(0, "#9c7a22");
	g.addColorStop(0.35, "#f3d77a");
	g.addColorStop(0.6, "#d4a93c");
	g.addColorStop(1, "#8a6a1c");
	ctx.fillStyle = g;
	const r = h * 0.14;
	ctx.beginPath();
	ctx.arc(cx, top + r, r, 0, Math.PI * 2);
	ctx.fill();
	ctx.beginPath();
	ctx.moveTo(cx - h * 0.17, top + h * 0.3);
	ctx.lineTo(cx + h * 0.17, top + h * 0.3);
	ctx.lineTo(cx + h * 0.05, top + h * 0.72);
	ctx.lineTo(cx - h * 0.05, top + h * 0.72);
	ctx.closePath();
	ctx.fill();
	ctx.fillRect(cx - h * 0.05, top + h * 0.7, h * 0.1, h * 0.12);
	ctx.fillRect(cx - h * 0.16, top + h * 0.82, h * 0.32, h * 0.18);
};

// A ball as an emblem, `d` px across, its top middle at (cx, top): seams
// drawn over it, or a band across its middle and the seams above and below.
const ball = (
	ctx: PicPen,
	cx: number,
	top: number,
	d: number,
	color: string,
	seams: string,
	band: boolean,
) => {
	const r = d / 2;
	const cy = top + r;
	const shape = new Path2D();
	shape.arc(cx, cy, r, 0, Math.PI * 2);
	ctx.save();
	ctx.fillStyle = color;
	ctx.fill(shape);
	cutPaint(ctx, { shape, box: { x: cx - r, y: top, w: d, h: d } }, (ctx) => {
		ctx.strokeStyle = seams;
		ctx.lineWidth = d * 0.06;
		if (band) {
			ctx.fillStyle = seams;
			ctx.fillRect(cx - r, cy - r * 0.36, d, r * 0.72);
			// (The seams: an arc over the top and one under the bottom, and one
			// down the middle of each.)
			ctx.beginPath();
			ctx.ellipse(cx, cy - r * 0.36, r * 0.62, r * 0.42, 0, Math.PI, 0);
			ctx.moveTo(cx + r * 0.62, cy + r * 0.36);
			ctx.ellipse(cx, cy + r * 0.36, r * 0.62, r * 0.42, 0, 0, Math.PI);
			ctx.moveTo(cx, cy - r);
			ctx.lineTo(cx, cy - r * 0.36);
			ctx.moveTo(cx, cy + r * 0.36);
			ctx.lineTo(cx, cy + r);
			ctx.stroke();
		} else {
			ctx.beginPath();
			ctx.moveTo(cx - r, cy);
			ctx.lineTo(cx + r, cy);
			ctx.moveTo(cx, cy - r);
			ctx.lineTo(cx, cy + r);
			ctx.moveTo(cx - r * 0.7, cy - r * 0.72);
			ctx.quadraticCurveTo(cx - r * 0.25, cy, cx - r * 0.7, cy + r * 0.72);
			ctx.moveTo(cx + r * 0.7, cy - r * 0.72);
			ctx.quadraticCurveTo(cx + r * 0.25, cy, cx + r * 0.7, cy + r * 0.72);
			ctx.stroke();
		}
	});
	ctx.restore();
	ctx.beginPath();
	ctx.arc(cx, cy, r - d * 0.03, 0, Math.PI * 2);
	ctx.strokeStyle = band ? color : seams;
	ctx.lineWidth = d * 0.06;
	if (band) {
		ctx.stroke();
	}
};

// A jersey drawn on a banner (a tank top), its top left at (x, y).
const jerseyPath = (
	ctx: PicPen | Path2D,
	x: number,
	y: number,
	w: number,
	h: number,
) => {
	const H = 100 * BANNER_SHAPES.jersey.aspect;
	if (!(ctx instanceof Path2D)) {
		ctx.beginPath();
	}
	bannerOutline("jersey").forEach(([u, v], k) => {
		const px = x + (u / 100) * w;
		const py = y + (v / H) * h;
		if (k === 0) {
			ctx.moveTo(px, py);
		} else {
			ctx.lineTo(px, py);
		}
	});
	ctx.closePath();
};

type Paint = {
	ctx: PicPen;
	px: number;
	style: BannerStyle;
	items: Item[];
	home: ArenaTeam | undefined;
	logos: Map<string, PicCanvas>;
	nowLogo?: string;
	field: string;
	// The boxes painted so far (in units), for the ground under a text.
	boxes: {
		x: number;
		y: number;
		w: number;
		h: number;
		color: string;
		// (A shape filled: whether a point's on it.)
		on?: (x: number, y: number) => boolean;
	}[];
};

// A color, for an item (its team's colors that season, or now).
const inkOf = (p: Paint, ink: string, own: Item | undefined): string => {
	if (ink.startsWith("#")) {
		return ink;
	}
	const i = Number(ink[1]);
	if (ink[0] === "n") {
		return teamColor(p.home, i, ["#8c1d40", "#f2c14e", "#ffffff"][i]!);
	}
	const colors = (own ?? p.items[0])?.colors;
	return (
		colors?.[i] || teamColor(p.home, i, ["#8c1d40", "#f2c14e", "#ffffff"][i]!)
	);
};

// A team's color for lettering that reads on what is under it (the field,
// or the box it is in): a color named outright is as named.
// A logo in one color (see BannerRow's logo), kept.
const tints = new WeakMap<PicCanvas, Map<string, PicCanvas>>();
const tinted = (logo: PicCanvas, color: string) => {
	let kept = tints.get(logo);
	if (!kept) {
		kept = new Map();
		tints.set(logo, kept);
	}
	let out = kept.get(color);
	if (!out) {
		out = makeCanvas();
		out.width = logo.width;
		out.height = logo.height;
		const c = pen2d(out);
		if (c) {
			c.drawImage(logo, 0, 0);
			c.globalCompositeOperation = "source-in";
			c.fillStyle = color;
			c.fillRect(0, 0, out.width, out.height);
		}
		kept.set(color, out);
	}
	return out;
};

// (For whether a point's on a shape: a canvas never drawn on.)
let tester: PicPen | null | undefined;
const pointTest = () => {
	if (tester === undefined) {
		tester = pen2d(makeCanvas());
	}
	return tester;
};

const readable = (
	p: Paint,
	ink: string,
	own: Item | undefined,
	x: number,
	y: number,
) => {
	const color = inkOf(p, ink, own);
	if (ink.startsWith("#")) {
		return color;
	}
	const box = p.boxes.findLast(
		(b) =>
			x >= b.x &&
			x <= b.x + b.w &&
			y >= b.y &&
			y <= b.y + b.h &&
			(!b.on || b.on(x, y)),
	);
	const ground = box?.color ?? p.field;
	return Math.abs(luminance(color) - luminance(ground)) < 0.2
		? inkOn(ground)
		: color;
};

// Words bent round a circle (see BannerRow's arc), their middle at the
// top of it (the bottom, bent the other way) - ctx at their middle, the font
// set.
const arcText = (
	p: Paint,
	r: Extract<BannerRow, { t: "text" }>,
	text: string,
	most: number,
	own: Item | undefined,
	x: number,
	y: number,
) => {
	const { ctx, px } = p;
	const R = r.arc! * px;
	const stretch = r.stretch ?? 1;
	const widths = [...text].map((c) => ctx.measureText(c).width * stretch);
	const total = widths.reduce((a, b) => a + b, 0);
	const k = total > most || (r.fit && r.w !== undefined) ? most / total : 1;
	const fill = readable(p, r.color ?? "c1", own, x, y);
	let along = -(total * k) / 2;
	[...text].forEach((c, i) => {
		const w = widths[i]! * k;
		const a = (along + w / 2) / R;
		ctx.save();
		ctx.translate(Math.sin(a) * R, R - Math.cos(a) * R);
		ctx.rotate(a);
		ctx.scale(stretch * k, 1);
		if (r.stroke !== undefined) {
			ctx.strokeStyle = inkOf(p, r.stroke, own);
			ctx.lineWidth = (2 * (r.strokeW ?? 1) * px) / (stretch * k);
			ctx.lineJoin = "round";
			ctx.strokeText(c, 0, 0);
		}
		ctx.fillStyle = fill;
		ctx.fillText(c, 0, 0);
		ctx.restore();
		along += w;
	});
};

// Names round a banner's edge (see BannerRow's "names"): shared out to its
// four sides by how long each is, each side's squeezed to fit.
const namesRound = (
	p: Paint,
	r: Extract<BannerRow, { t: "names" }>,
	names: string[],
	shape: BannerShape,
	own: Item | undefined,
) => {
	const { ctx, px } = p;
	if (names.length === 0) {
		return;
	}
	const sep = r.sep ?? " \u2022 ";
	const W = 100 - 2 * r.inset;
	const H = 100 * BANNER_SHAPES[shape].aspect - 2 * r.inset;
	const font = BANNER_FONTS[r.font ?? "arial"];
	ctx.save();
	ctx.font = `${r.weight ?? 700} ${r.size * px}px ${lettersWith(font, "sans-serif")}`;
	ctx.fillStyle = inkOf(p, r.color ?? "c0", own);
	ctx.textAlign = "center";
	ctx.textBaseline = "middle";
	const all = names.map((n) => (r.upper ? n.toUpperCase() : n));
	const lens = all.map((n) => ctx.measureText(n + sep).width);
	const total = lens.reduce((a, b) => a + b, 0);
	// (Top, right, bottom, left: a corner's worth off each.)
	const sides = [W, H, W, H].map((l) => l - 2 * r.size);
	const perim = sides.reduce((a, b) => a + b, 0);
	const groups: string[][] = [[], [], [], []];
	let at = 0;
	let side = 0;
	let edge = sides[0]! / perim;
	all.forEach((n, i) => {
		const mid = (at + lens[i]! / 2) / total;
		while (side < 3 && mid > edge) {
			side++;
			edge += sides[side]! / perim;
		}
		groups[side]!.push(n);
		at += lens[i]!;
	});
	const c = r.inset + r.size / 2;
	const spots: [number, number, number][] = [
		[50, c, 0],
		[100 - c, r.inset + H / 2, Math.PI / 2],
		[50, r.inset + H - r.size / 2, 0],
		[c, r.inset + H / 2, -Math.PI / 2],
	];
	groups.forEach((g, k) => {
		if (g.length === 0) {
			return;
		}
		const text = g.join(sep);
		const [x, y, a] = spots[k]!;
		const most = sides[k]! * px;
		const w = ctx.measureText(text).width;
		ctx.save();
		ctx.translate(x * px, y * px);
		ctx.rotate(a);
		if (w > most) {
			ctx.scale(most / w, 1);
		}
		ctx.fillText(text, 0, 0);
		ctx.restore();
	});
	ctx.restore();
};

const paintRows = (
	p: Paint,
	rows: BannerRow[],
	ox: number,
	oy: number,
	own: Item | undefined,
) => {
	const { ctx, px } = p;
	for (const r of rows) {
		switch (r.t) {
			case "text": {
				let text = fill(r.text, p.items, own, r);
				if (r.upper) {
					text = text.toUpperCase();
				}
				if (text.trim() === "") {
					break;
				}
				const x = ox + (r.x ?? 50);
				const y = oy + r.y;
				const font = BANNER_FONTS[r.font ?? "arial"];
				const weight =
					r.weight ??
					("weight" in font && !font.weight.includes(" ")
						? Number(font.weight)
						: 700);
				ctx.save();
				ctx.font = `${r.italic ? "italic " : ""}${weight} ${Math.max(1, r.size * px)}px ${lettersWith(font, "sans-serif")}`;
				ctx.textAlign = r.align ?? "center";
				ctx.textBaseline = "middle";
				if (r.spacing !== undefined && "letterSpacing" in ctx) {
					ctx.letterSpacing = `${r.spacing * px}px`;
				}
				ctx.translate(x * px, y * px);
				if (r.rot) {
					ctx.rotate((r.rot * Math.PI) / 180);
				}
				const most = (r.w ?? (r.rot ? 400 : 92)) * px;
				const lines = text.split("\n");
				if (r.arc) {
					arcText(p, r, text, most, own, x, y);
					ctx.restore();
					break;
				}
				// (Lines too wide all squeezed alike, as one block of type.)
				const widest = Math.max(
					...lines.map((l) => ctx.measureText(l).width * (r.stretch ?? 1)),
				);
				lines.forEach((line, k) => {
					// (Its ink itself in the middle, not the type's box.)
					let ly = (k - (lines.length - 1) / 2) * r.size * 1.08 * px;
					if (r.inked) {
						ctx.textBaseline = "alphabetic";
						const m = ctx.measureText(line);
						ly += (m.actualBoundingBoxAscent - m.actualBoundingBoxDescent) / 2;
					}
					// (Squeezed across to fit, not shrunk - or made just as wide.)
					const fitted = r.fit && r.w !== undefined;
					const w = fitted
						? ctx.measureText(line).width * (r.stretch ?? 1)
						: widest;
					ctx.save();
					if (w > most || (fitted && w > 0)) {
						ctx.scale(((r.stretch ?? 1) * most) / w, 1);
					} else if (r.stretch !== undefined) {
						ctx.scale(r.stretch, 1);
					}
					if (r.stroke !== undefined) {
						ctx.strokeStyle = inkOf(p, r.stroke, own);
						ctx.lineWidth = 2 * (r.strokeW ?? 1) * px;
						ctx.lineJoin = "round";
						ctx.strokeText(line, 0, ly);
					}
					ctx.fillStyle = readable(p, r.color ?? "c1", own, x, y);
					ctx.fillText(line, 0, ly);
					ctx.restore();
				});
				ctx.restore();
				break;
			}
			case "logo": {
				const url = r.now ? p.nowLogo : (own ?? p.items[0])?.imgURL;
				const logo = url ? p.logos.get(url) : undefined;
				if (!logo) {
					break;
				}
				const w = (r.w ?? 80) * px;
				const h = r.h * px;
				const k = Math.min(w / logo.width, h / logo.height);
				const lw = logo.width * k;
				const lh = logo.height * k;
				ctx.drawImage(
					r.tint ? tinted(logo, inkOf(p, r.tint, own)) : logo,
					(ox + (r.x ?? 50)) * px - lw / 2,
					(oy + r.y) * px + (h - lh) / 2,
					lw,
					lh,
				);
				break;
			}
			case "trophy":
				trophy(
					ctx,
					(ox + (r.x ?? 50)) * px,
					(oy + r.y) * px,
					r.h * px,
					p.logos.get(LEAGUE_TROPHY),
				);
				break;
			case "ball":
				ball(
					ctx,
					(ox + (r.x ?? 50)) * px,
					(oy + r.y) * px,
					r.h * px,
					inkOf(p, r.color, own),
					inkOf(p, r.seams, own),
					!!r.band,
				);
				break;
			case "box": {
				const color = r.color ? inkOf(p, r.color, own) : undefined;
				ctx.beginPath();
				ctx.roundRect(
					(ox + r.x) * px,
					(oy + r.y) * px,
					r.w * px,
					r.h * px,
					(r.r ?? 0) * px,
				);
				if (color) {
					ctx.fillStyle = color;
					ctx.fill();
					p.boxes.push({ x: ox + r.x, y: oy + r.y, w: r.w, h: r.h, color });
				}
				if (r.line) {
					ctx.strokeStyle = inkOf(p, r.line, own);
					ctx.lineWidth = (r.lineW ?? 1) * px;
					ctx.stroke();
				}
				break;
			}
			case "names":
				namesRound(p, r, (own ?? p.items[0])?.roster ?? [], p.style.shape, own);
				break;
			case "path": {
				let path: Path2D;
				try {
					path = new Path2D(r.d);
				} catch {
					break;
				}
				ctx.save();
				ctx.translate(ox * px, oy * px);
				ctx.scale(px, px);
				if (r.color) {
					const color = inkOf(p, r.color, own);
					ctx.fillStyle = color;
					ctx.fill(path);
					const at = { ox, oy };
					p.boxes.push({
						x: -1e4,
						y: -1e4,
						w: 2e4,
						h: 2e4,
						color,
						on: (x, y) =>
							pointTest()?.isPointInPath(path, x - at.ox, y - at.oy) ?? false,
					});
				}
				if (r.line) {
					ctx.strokeStyle = inkOf(p, r.line, own);
					ctx.lineWidth = r.lineW ?? 1;
					ctx.lineJoin = "round";
					ctx.stroke(path);
				}
				ctx.restore();
				break;
			}
			case "poly": {
				ctx.beginPath();
				for (const [x, y] of r.pts) {
					ctx.lineTo((ox + x) * px, (oy + y) * px);
				}
				ctx.closePath();
				if (r.color) {
					ctx.fillStyle = inkOf(p, r.color, own);
					ctx.fill();
				}
				if (r.line) {
					ctx.strokeStyle = inkOf(p, r.line, own);
					ctx.lineWidth = (r.lineW ?? 1) * px;
					ctx.lineJoin = "miter";
					ctx.stroke();
				}
				break;
			}
			case "stars": {
				ctx.fillStyle = inkOf(p, r.color, own);
				for (let k = 0; k < r.n; k++) {
					const a = (k / r.n) * 2 * Math.PI;
					const sx = r.ring
						? ox + r.x + (Math.sin(a) * r.ring) / 2
						: ox + r.x + (r.across ? k * r.gap : 0);
					const sy = r.ring
						? oy + r.y - (Math.cos(a) * r.ring) / 2
						: oy + r.y + (r.across ? 0 : k * r.gap);
					star(ctx, sx * px, sy * px, (r.size / 2) * px);
				}
				break;
			}
			case "jersey": {
				const x = (ox + r.x) * px;
				const y = (oy + r.y) * px;
				const w = r.w * px;
				const h = r.h * px;
				const shape = new Path2D();
				jerseyPath(shape, x, y, w, h);
				ctx.save();
				ctx.fillStyle = inkOf(p, r.color, own);
				ctx.fill(shape);
				cutPaint(ctx, { shape, box: { x, y, w, h } }, (ctx) => {
					if (r.stripes) {
						ctx.fillStyle = inkOf(p, r.stripes, own);
						ctx.fillRect(x, y + h * 0.82, w, h * 0.05);
						ctx.fillRect(x + w * 0.04, y, w * 0.04, h);
						ctx.fillRect(x + w * 0.92, y, w * 0.04, h);
					}
					if (r.trim) {
						ctx.strokeStyle = inkOf(p, r.trim, own);
						ctx.lineWidth = Math.max(1, w * 0.07);
						jerseyPath(ctx, x, y, w, h);
						ctx.stroke();
					}
				});
				ctx.restore();
				p.boxes.push({
					x: ox + r.x,
					y: oy + r.y,
					w: r.w,
					h: r.h,
					color: inkOf(p, r.color, own),
				});
				break;
			}
			case "each": {
				const cols = r.cols ?? 1;
				p.items.forEach((it, k) => {
					const col = k % cols;
					const row = Math.floor(k / cols);
					paintRows(
						p,
						r.rows,
						ox + (r.x ?? 0) + col * (r.dx ?? 0),
						oy + r.y + row * (r.dy ?? 0),
						it,
					);
				});
				break;
			}
		}
	}
};

const faceOf = (
	style: BannerStyle,
	items: Item[],
	home: ArenaTeam | undefined,
	logos: Map<string, PicCanvas>,
	nowLogo: string | undefined,
): BannerFace => {
	const probe = {
		ctx: undefined as unknown as PicPen,
		px: 1,
		style,
		items,
		home,
		logos,
		nowLogo,
		field: "",
		boxes: [],
	} satisfies Paint;
	const field = inkOf(probe, style.field, undefined);
	return {
		shape: style.shape,
		scale: style.scale ?? 1,
		back: style.back ? inkOf(probe, style.back, undefined) : field,
		paint: (ctx, px) => {
			const shape = new Path2D();
			outlinePath(shape, style.shape, px);
			ctx.save();
			ctx.fillStyle = field;
			ctx.fill(shape);
			const box = outlineBox(style.shape, px);
			cutPaint(ctx, { shape, box }, (ctx) => {
				const p: Paint = { ...probe, ctx, px, field, boxes: [] };
				if (style.pinstripes) {
					ctx.fillStyle = inkOf(p, style.pinstripes, undefined);
					const H = 100 * BANNER_SHAPES[style.shape].aspect;
					for (let x = 4; x < 100; x += 5) {
						ctx.fillRect((x - 0.3) * px, 0, 0.6 * px, H * px);
					}
				}
				paintRows(p, style.rows, 0, 0, undefined);
				// Its edges, the outermost first, each in from the last: drawn the
				// innermost first, from the edge to as far in as it goes (the
				// outline's line twice as wide, the half inside it kept), each
				// further out over it.
				let inset = (style.edges ?? []).reduce((sum, e) => sum + e.w, 0);
				for (const e of [...(style.edges ?? [])].reverse()) {
					outlinePath(ctx, style.shape, px);
					ctx.strokeStyle = inkOf(p, e.color, undefined);
					ctx.lineWidth = 2 * inset * px;
					ctx.lineJoin = "miter";
					ctx.stroke();
					inset -= e.w;
				}
			});
			ctx.restore();
		},
	};
};

// A team's banners in its style, in the order they hang: each kind's items
// (oldest first) `per` to a banner.
export const styledBanners = (
	looks: ArenaLooks,
	home: (ArenaTeam & { imgURL?: string }) | undefined,
	logos: Map<string, PicCanvas>,
): BannerFace[] => {
	const set = looks.bannerStyle;
	if (!set) {
		return [];
	}
	const honors = looks.honors ?? [];
	const itemsOf = (kind: BannerKind): Item[] =>
		kind === "retired"
			? looks.retired.map((r) => retiredItem(r, home))
			: honors.filter((h) => h.kind === kind).map((h) => honorItem(h, home));
	const out: BannerFace[] = [];
	for (const kind of bannerOrder(set)) {
		const style = set[kind]!;
		const items = itemsOf(kind);
		const per = Math.max(1, style.per ?? 1);
		for (let i = 0; i < items.length; i += per) {
			out.push({
				...faceOf(style, items.slice(i, i + per), home, logos, home?.imgURL),
				number: kind === "retired",
			});
		}
	}
	return out;
};

// The Barn, 2025–26 and 2026–27 (see barn.md). Use the league's retirements only.
// The cloth and type layout approximate the photographs.
export const barnBannerLooks = (
	arena: ArenaLooks | undefined,
	key: string | undefined,
	sid: number | undefined,
	season: number | undefined,
): ArenaLooks | undefined => {
	if (
		key !== "barn" ||
		sid === undefined ||
		(season !== 2026 && season !== 2027) ||
		!arena?.retired?.length ||
		arena.site ||
		arena.own ||
		arena.bannerStyle
	) {
		return arena;
	}
	const color = "#7a0019";
	if (season === 2026) {
		// End-wall portraits. The logo row reads imgURL. Never substitute a team crest.
		return {
			...arena,
			retired: arena.retired.map(({ imgURL, ...row }) =>
				row.portraitURL ? { ...row, imgURL: row.portraitURL } : row,
			),
			bannerStyle: {
				retired: {
					shape: "tall",
					field: "#15141a",
					rows: [
						{ t: "text", text: "{last}", y: 20, size: 15, w: 90, upper: true, color: "#ffffff" },
						{ t: "logo", y: 33, h: 98, w: 94 },
						{ t: "text", text: "{number}", y: 164, size: 52, w: 86, color, stroke: "#ffffff", strokeW: 1 },
					],
				},
			},
		};
	}
	return {
		...arena,
		bannerStyle: {
			retired: {
				shape: "swallow",
				field: "#ffcc33",
				rows: [
					{ t: "box", x: 0, y: 210, w: 100, h: 40, color },
					{ t: "text", text: "{number}", y: 75, size: 76, w: 90, color },
					{ t: "text", text: "{last}", y: 153, size: 18, w: 90, upper: true, color },
				],
			},
		},
	};
};

// Vertical flag between the Barn's player panels. Reuse the tall cloth
// at 1.75 times panel size, raising its top to keep the bottoms level.
export const barnWall = (faces: BannerFace[]): BannerFace[] => {
	const numbers = faces.filter(face => face.number);
	const mid = Math.floor(numbers.length / 2);
	const flag: BannerFace = {
		shape: "tall",
		scale: 1.75,
		rise: 9,
		number: true, // shares the number run, never a league retirement
		back: "#ffffff",
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = "#ffffff";
			ctx.fillRect(0, 0, 100, 200);
			ctx.fillStyle = "#b31942";
			for (let i = 0; i < 13; i += 2) {
				ctx.fillRect((100 * i) / 13, 0, 100 / 13, 200);
			}
			ctx.fillStyle = "#0a3161";
			ctx.fillRect(0, 0, 700 / 13, 80);
			ctx.fillStyle = "#ffffff";
			for (let col = 0; col < 9; col++) {
				for (let row = col % 2; row < 11; row += 2) {
					const x = ((col + 1) * 70) / 13;
					const y = ((row + 1) * 80) / 12;
					ctx.beginPath();
					for (let k = 0; k < 10; k++) {
						const r = k % 2 ? 1 : 2.4;
						const a = k * Math.PI / 5;
						ctx.lineTo(x + r * Math.sin(a), y - r * Math.cos(a));
					}
					ctx.fill();
				}
			}
		},
	};
	return [
		...faces.filter(face => !face.number),
		...numbers.slice(0, mid),
		flag,
		...numbers.slice(mid),
	];
};
