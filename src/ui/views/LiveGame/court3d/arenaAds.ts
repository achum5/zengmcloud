import {
	along,
	centered,
	type BoardFace,
	type Letters,
	type Piece,
	picturePiece,
	sideBySide,
	wordsPiece,
} from "./boardArt.ts";
import type { PicPen, PicSource } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import type { ArenaAdSpot, ArenaAdStyle } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";

// THE ADS ROUND THE FLOOR: on the scorer's table, the boards along the
// stands and behind the baskets, the board over center court - in turn with
// the team's own screens (see boardAt). Each building has its sponsors, the
// same every game in it: made-up ones picked for it (see adsFor), or the
// team's own, set on its court (CourtStyle.arenaAds) - which board has
// which, and when, in adPlanFor.

// A sponsor's mark beside its name, drawn: a ring, a bolt, a star...
export type AdMark =
	| "ring"
	| "bolt"
	| "star"
	| "chevron"
	| "wave"
	| "plus"
	| "peak"
	| "drop"
	| "shield"
	| "play"
	| "leaf"
	| "arrow"
	| "diamond"
	| "none";

export type ArenaAd = {
	text: string;
	// A line under the name (what it is: "Credit Union", "Sports Drink").
	sub?: string;
	// The board's colors, left to right; the name's; and the mark's (and
	// the line under it).
	bg: string;
	bg2: string;
	fg: string;
	accent: string;
	mark: AdMark;
	italic?: boolean;
	// The brand's own lettering (its name as it writes it: `text`).
	face?: BoardFace;
	// What it sells is of the last few decades: none in an old building.
	modern?: true;
	// The team's own picture for it, once loaded: drawn in place of the
	// name and mark, fitted to the board.
	picture?: PicSource;
};

// Sponsors nobody has heard of - none a real company.
const SPONSORS: ArenaAd[] = [
	{
		text: "Zestora",
		face: "serif",
		sub: "COLA",
		bg: "#b3121b",
		bg2: "#e3232c",
		fg: "#ffffff",
		accent: "#ffd23f",
		mark: "bolt",
		italic: true,
	},
	{
		text: "Brightwell",
		face: "slab",
		sub: "BANK",
		bg: "#0f3b2e",
		bg2: "#1d6b4f",
		fg: "#ffffff",
		accent: "#d9c27a",
		mark: "peak",
	},
	{
		text: "ORBITRON",
		face: "wide",
		sub: "AIRLINES",
		bg: "#0b1f4d",
		bg2: "#1e5fbf",
		fg: "#ffffff",
		accent: "#7fd3ff",
		mark: "ring",
	},
	{
		text: "Harborly",
		face: "round",
		sub: "HEALTH",
		bg: "#0a6e78",
		bg2: "#14a3a8",
		fg: "#ffffff",
		accent: "#ffffff",
		mark: "plus",
	},
	{
		text: "VELOCADE",
		face: "wide",
		sub: "FITNESS",
		modern: true,
		bg: "#0c0d10",
		bg2: "#1b1e24",
		fg: "#c8ff2e",
		accent: "#c8ff2e",
		mark: "wave",
		italic: true,
	},
	{
		text: "pixelpop",
		face: "round",
		sub: "GAMES",
		modern: true,
		bg: "#5a138f",
		bg2: "#d12a8c",
		fg: "#ffffff",
		accent: "#4ff0ff",
		mark: "diamond",
	},
	{
		text: "FROSTBYTE",
		face: "condensed",
		sub: "SPORTS DRINK",
		modern: true,
		bg: "#0d4fa3",
		bg2: "#3aa6f2",
		fg: "#ffffff",
		accent: "#d6f3ff",
		mark: "drop",
		italic: true,
	},
	{
		text: "IRONVALE",
		face: "grotesque",
		sub: "TRUCKS",
		bg: "#2a2c30",
		bg2: "#45484f",
		fg: "#ffcc1a",
		accent: "#ffcc1a",
		mark: "shield",
	},
	{
		text: "glimmerbox",
		face: "round",
		sub: "STREAMING",
		modern: true,
		bg: "#08080a",
		bg2: "#24180a",
		fg: "#f4c24a",
		accent: "#f4c24a",
		mark: "play",
	},
	{
		text: "Copper Hollow",
		face: "slab",
		sub: "BREWING CO.",
		bg: "#5c2d12",
		bg2: "#a4552a",
		fg: "#fff3e0",
		accent: "#f2b46d",
		mark: "leaf",
	},
	{
		text: "AUROWAY",
		face: "wide",
		sub: "MOTORS",
		bg: "#101820",
		bg2: "#16424d",
		fg: "#ffffff",
		accent: "#4fe3c2",
		mark: "chevron",
		italic: true,
	},
	{
		text: "QUIKRUN",
		face: "condensed",
		sub: "DELIVERY",
		modern: true,
		bg: "#e0560f",
		bg2: "#f78a1d",
		fg: "#ffffff",
		accent: "#1a1a1a",
		mark: "arrow",
		italic: true,
	},
	{
		text: "Starlio's",
		face: "serif",
		sub: "PIZZA",
		bg: "#b51717",
		bg2: "#d8341c",
		fg: "#ffe14d",
		accent: "#ffffff",
		mark: "star",
	},
	{
		text: "KESTRELLE",
		face: "serif",
		sub: "WATCHES",
		bg: "#121316",
		bg2: "#2b2e34",
		fg: "#e6e6e6",
		accent: "#b7b7b7",
		mark: "ring",
	},
	{
		text: "Bluepine",
		face: "grotesque",
		sub: "CREDIT UNION",
		bg: "#123c7a",
		bg2: "#1f63b5",
		fg: "#ffffff",
		accent: "#9fd4ff",
		mark: "peak",
	},
	{
		text: "SunHarbor",
		face: "grotesque",
		sub: "SOLAR",
		modern: true,
		bg: "#f2a20c",
		bg2: "#ffd23c",
		fg: "#1b1b1b",
		accent: "#c0390b",
		mark: "star",
	},
	{
		text: "Northlake",
		face: "slab",
		sub: "INSURANCE",
		bg: "#1d2b45",
		bg2: "#2f4a78",
		fg: "#ffffff",
		accent: "#f2c14e",
		mark: "shield",
	},
	{
		text: "wavelink",
		face: "round",
		sub: "WIRELESS",
		modern: true,
		bg: "#6b0fb3",
		bg2: "#2e3bd6",
		fg: "#ffffff",
		accent: "#ffffff",
		mark: "wave",
	},
	{
		text: "Greenleaf",
		face: "serif",
		sub: "GROCERS",
		bg: "#1f7a2e",
		bg2: "#3fae3b",
		fg: "#ffffff",
		accent: "#e9f7b0",
		mark: "leaf",
	},
	{
		text: "TOPSPIN",
		face: "condensed",
		sub: "SPORTSBOOK",
		modern: true,
		bg: "#07120b",
		bg2: "#0e3b1d",
		fg: "#3dff7a",
		accent: "#3dff7a",
		mark: "diamond",
		italic: true,
	},
];

// How many sponsors a building has up at the least.
export const ADS_SHOWN = 4;

const HEX = /^#[\da-f]{6}$/i;
const lighten = (c: string, k: number) => {
	const n = Number.parseInt(c.slice(1), 16);
	const ch = (v: number) =>
		Math.max(0, Math.min(255, Math.round(v + (255 - v) * k)));
	return `#${[(n >> 16) & 255, (n >> 8) & 255, n & 255]
		.map((v) => ch(v).toString(16).padStart(2, "0"))
		.join("")}`;
};

// The team's own, in its colors where it gave none.
const adsOwn = (
	colors: [string, string, string] | undefined,
	own: ArenaAdStyle[] | undefined,
	pictures?: (url: string) => ArenaAd["picture"],
): ArenaAd[] => {
	const c0 = colors?.[0] && HEX.test(colors[0]) ? colors[0] : "#8c1d40";
	const c1 = colors?.[1] && HEX.test(colors[1]) ? colors[1] : "#ffffff";
	const out: ArenaAd[] = [];
	for (const a of own ?? []) {
		const text = (a.text ?? "").trim();
		const picture = a.imageURL ? pictures?.(a.imageURL) : undefined;
		if (!text && !a.imageURL) {
			continue;
		}
		const bg = a.bg && HEX.test(a.bg) ? a.bg : c0;
		out.push({
			text: text.toUpperCase(),
			...(a.sub?.trim() ? { sub: a.sub.trim().toUpperCase() } : {}),
			bg,
			bg2: lighten(bg, 0.18),
			fg: a.fg && HEX.test(a.fg) ? a.fg : c1,
			accent: a.fg && HEX.test(a.fg) ? a.fg : c1,
			mark: "none",
			...(picture ? { picture } : {}),
		});
	}
	return out;
};
// The building's ads: the team's own first, all it set, and if they are
// fewer than ADS_SHOWN the rest made-up sponsors picked for the building -
// the same every game in it.
export const adsFor = (
	key: string,
	colors: [string, string, string] | undefined,
	own: ArenaAdStyle[] | undefined,
	pictures?: (url: string) => ArenaAd["picture"],
	// (An old building's: see bowlData.ts ArenaBowl.painted.)
	old = false,
): ArenaAd[] => {
	const out = adsOwn(colors, own, pictures);
	const r = makeCourtRng(`ads|${key}`);
	const pool = SPONSORS.filter((ad) => !old || !ad.modern);
	while (out.length < ADS_SHOWN && pool.length > 0) {
		out.push(pool.splice(Math.floor(r() * pool.length), 1)[0]!);
	}
	return out;
};

// WHICH BOARD HAS WHICH SPONSOR, AND WHEN. As in the real buildings
// (watched on film, 2026-27 games): each board one sponsor at a time, for
// AD_SECONDS of the game's own clock - changed over at :30 and :00, stood
// still while the clock is (see clock.ts adTurnAt). A building's baskets
// show what its table does; where they have sponsors of their own, they run
// their own list, half as fast. The team's own screen comes round once in
// a list. And some places are one sponsor's all night: the ends of the
// table, the arm by the glass, the pads.
export type AdBoard = "table" | "basket" | "ribbon";
export type AdPlan = {
	// Every sponsor that takes turns on a board (as its screen's number has
	// them: "ad0"...).
	ads: ArenaAd[];
	// Each board's turns: a sponsor's number, or the team's own screen.
	turns: Record<AdBoard, readonly (number | "name")[]>;
	// How many of the clock's turns each stays up.
	each: Record<AdBoard, number>;
	plates: ArenaAd[];
	arm?: ArenaAd;
	pad?: ArenaAd;
	// The signs on its scoreboard, where its team says what they are, or where
	// it is a building from before there were screens (`own`: the team's, none
	// of them made up): over it and under it (as many as it has room for, the first
	// first), and the watchmaker's round its clock.
	// (And, of the team's own that say so, those on its scorer's table and
	// along its balcony.)
	painted?: {
		own?: boolean;
		overs: ArenaAd[];
		unders: ArenaAd[];
		watch: ArenaAd;
		table: ArenaAd[];
		ribbon: ArenaAd[];
	};
};
const TURNING: AdBoard[] = ["table", "basket", "ribbon"];
export const adPlanFor = (
	key: string,
	colors: [string, string, string] | undefined,
	own: ArenaAdStyle[] | undefined,
	pictures?: (url: string) => ArenaAd["picture"],
	old = false,
): AdPlan => {
	const shown = (own ?? []).filter((a) => !!a.text?.trim() || !!a.imageURL);
	const on = (a: ArenaAdStyle, spot: ArenaAdSpot) =>
		a.on ? a.on.includes(spot) : (TURNING as ArenaAdSpot[]).includes(spot);
	const at = (spot: ArenaAdSpot) =>
		adsOwn(
			colors,
			shown.filter((a) => on(a, spot)),
			pictures,
		);
	const turning = shown.filter((a) => TURNING.some((spot) => on(a, spot)));
	const ads = adsFor(key, colors, turning, pictures, old);
	const turns = {} as Record<AdBoard, (number | "name")[]>;
	for (const spot of TURNING) {
		// (Its own sponsors - and with too few of them to go round, the
		// building's others after.)
		const its = ads
			.map((_, i) => i)
			.filter((i) => {
				const a = turning[i];
				return !a || on(a, spot);
			});
		const rest = ads.map((_, i) => i).filter((i) => !its.includes(i));
		turns[spot] = [
			...its,
			...rest.slice(0, Math.max(0, ADS_SHOWN - its.length)),
			"name",
		];
	}
	const [arm] = at("arm");
	const [pad] = at("pad");
	const overs = at("boardTop");
	const unders = at("boardFoot");
	// (The team's own say what is on its board, or the made-up ones do.)
	const placed = shown.filter((a) => a.on);
	const signsAt = (spot: AdBoard) =>
		adsOwn(
			colors,
			placed.filter((a) => on(a, spot)),
			pictures,
		);
	const known = overs.length + unders.length > 0;
	return {
		ads,
		turns,
		each: {
			table: 1,
			basket: turning.some((a) => on(a, "basket") && !on(a, "table")) ? 2 : 1,
			ribbon: 1,
		},
		plates: at("plate").slice(0, 2),
		...(arm ? { arm } : {}),
		...(pad ? { pad } : {}),
		...(old || known
			? {
					painted: {
						own: known,
						overs: known ? overs : [ads[0]!, ads[2]!],
						unders: known ? unders : [ads[1]!, ads[3]!],
						watch: overs[0] ?? SPONSORS.find((ad) => ad.sub === "WATCHES")!,
						table: signsAt("table"),
						ribbon: signsAt("ribbon"),
					},
				}
			: {}),
	};
};
// What a board shows on a turn of the clock (see AdPlan).
export type AdScreen = "name" | `ad${number}`;
export const adOn = (
	plan: Pick<AdPlan, "turns" | "each">,
	board: AdBoard,
	turn: number,
): AdScreen => {
	const list = plan.turns[board];
	const it =
		list[Math.floor(Math.max(0, turn) / plan.each[board]) % list.length];
	return it === undefined || it === "name" ? "name" : `ad${it}`;
};
// The sponsor a screen is, if it is one.
export const adOf = (ads: ArenaAd[] | undefined, screen: string) => {
	const ad = /^ad(\d+)$/.exec(screen);
	return ad ? ads?.[Number(ad[1])] : undefined;
};

// One sponsor's mark in a square `s` px across centred at (x, y).
const drawMark = (
	ctx: PicPen,
	mark: AdMark,
	x: number,
	y: number,
	s: number,
	color: string,
) => {
	const r = s / 2;
	ctx.save();
	ctx.translate(x, y);
	ctx.fillStyle = color;
	ctx.strokeStyle = color;
	ctx.lineWidth = Math.max(1, s * 0.14);
	ctx.lineJoin = "round";
	ctx.lineCap = "round";
	const poly = (pts: [number, number][]) => {
		ctx.beginPath();
		pts.forEach(([px, py], i) =>
			i ? ctx.lineTo(px * r, py * r) : ctx.moveTo(px * r, py * r),
		);
		ctx.closePath();
		ctx.fill();
	};
	switch (mark) {
		case "ring":
			ctx.beginPath();
			ctx.arc(0, 0, r * 0.78, 0, Math.PI * 2);
			ctx.stroke();
			ctx.beginPath();
			ctx.ellipse(0, 0, r * 0.95, r * 0.32, -0.45, 0, Math.PI * 2);
			ctx.lineWidth = Math.max(1, s * 0.07);
			ctx.stroke();
			break;
		case "bolt":
			poly([
				[0.2, -1],
				[-0.55, 0.12],
				[-0.02, 0.12],
				[-0.25, 1],
				[0.55, -0.15],
				[0.05, -0.15],
			]);
			break;
		case "star": {
			const pts: [number, number][] = [];
			for (let k = 0; k < 10; k++) {
				const a = -Math.PI / 2 + (k * Math.PI) / 5;
				const rr = k % 2 ? 0.42 : 1;
				pts.push([Math.cos(a) * rr, Math.sin(a) * rr]);
			}
			poly(pts);
			break;
		}
		case "chevron":
			poly([
				[-0.9, -0.7],
				[-0.2, -0.7],
				[0.6, 0],
				[-0.2, 0.7],
				[-0.9, 0.7],
				[-0.1, 0],
			]);
			break;
		case "wave":
			for (const dy of [-0.35, 0.25]) {
				ctx.beginPath();
				ctx.moveTo(-r * 0.95, dy * r);
				ctx.bezierCurveTo(
					-r * 0.4,
					(dy - 0.55) * r,
					r * 0.1,
					(dy + 0.55) * r,
					r * 0.95,
					dy * r,
				);
				ctx.stroke();
			}
			break;
		case "plus":
			ctx.fillRect(-r * 0.25, -r * 0.85, r * 0.5, r * 1.7);
			ctx.fillRect(-r * 0.85, -r * 0.25, r * 1.7, r * 0.5);
			break;
		case "peak":
			poly([
				[-1, 0.8],
				[-0.25, -0.75],
				[0.12, -0.05],
				[0.38, -0.45],
				[1, 0.8],
			]);
			break;
		case "drop":
			ctx.beginPath();
			ctx.moveTo(0, -r);
			ctx.bezierCurveTo(r * 0.9, -r * 0.05, r * 0.75, r, 0, r);
			ctx.bezierCurveTo(-r * 0.75, r, -r * 0.9, -r * 0.05, 0, -r);
			ctx.fill();
			break;
		case "shield":
			poly([
				[-0.8, -0.85],
				[0.8, -0.85],
				[0.8, 0.05],
				[0, 0.95],
				[-0.8, 0.05],
			]);
			break;
		case "play":
			ctx.beginPath();
			ctx.arc(0, 0, r * 0.9, 0, Math.PI * 2);
			ctx.lineWidth = Math.max(1, s * 0.09);
			ctx.stroke();
			poly([
				[-0.3, -0.45],
				[0.5, 0],
				[-0.3, 0.45],
			]);
			break;
		case "leaf":
			ctx.beginPath();
			ctx.moveTo(-r * 0.85, r * 0.85);
			ctx.quadraticCurveTo(-r * 0.9, -r * 0.9, r * 0.85, -r * 0.85);
			ctx.quadraticCurveTo(r * 0.9, r * 0.9, -r * 0.85, r * 0.85);
			ctx.fill();
			break;
		case "arrow":
			poly([
				[-0.95, -0.25],
				[0.15, -0.25],
				[0.15, -0.7],
				[0.95, 0],
				[0.15, 0.7],
				[0.15, 0.25],
				[-0.95, 0.25],
			]);
			break;
		case "diamond":
			poly([
				[0, -1],
				[0.75, 0],
				[0, 1],
				[-0.75, 0],
			]);
			break;
		case "none":
			break;
	}
	ctx.restore();
};

// One ad across the board from (x, y), `w` x `h` px: a sponsor's mark and
// name on its color, or the team's picture for it. Along a long board (the
// table, a wall, a ribbon) as many times as it fits whole, what the sponsor
// is between them; on a squarer one once, as big as it goes.
// (What a sponsor is, in this; its name, in its own - or, one of the team's
// own words, in that.)
const AD_FACE: BoardFace = "condensed";
const SUB_FACE: BoardFace = "narrow";
export const adFaces = (ad: ArenaAd): BoardFace[] => [
	...(ad.picture ? [] : [ad.face ?? AD_FACE]),
	...(ad.sub ? [SUB_FACE] : []),
];
const LONG = 5;
const SQUARE = 2.2;
export const paintAd = (
	ctx: PicPen,
	x: number,
	y: number,
	w: number,
	h: number,
	ad: ArenaAd,
) => {
	cutPaint(ctx, { x, y, w, h }, (ctx) => {
		ctx.save();
		ctx.translate(x, y);
		// (Its color, a little deeper toward its foot.)
		const g = ctx.createLinearGradient(0, 0, 0, h);
		g.addColorStop(0, ad.bg2);
		g.addColorStop(0.7, ad.bg);
		ctx.fillStyle = g;
		ctx.fillRect(0, 0, w, h);
		const mid = h / 2;
		const long = w > h * LONG;
		const { picture } = ad;
		if (picture && picture.width > 0 && picture.height > 0) {
			// (Its logo a little in from the edges of a long board, as the real
			// ones have it, what it says between.)
			along(
				w,
				h * 0.8,
				picturePiece(ctx, picture, mid, h * (long ? 0.7 : 0.84), w * 0.92),
				long && ad.sub
					? wordsPiece(ctx, ad.sub, mid, h * 0.3, { face: SUB_FACE }, ad.accent)
					: undefined,
			);
			ctx.restore();
			return;
		}
		const name: Letters = {
			face: ad.face ?? AD_FACE,
			italic: ad.italic,
		};
		const small: Letters = { face: SUB_FACE };
		const markOf = (s: number, at = mid): Piece[] =>
			ad.mark === "none"
				? []
				: [
						{
							wide: s,
							draw: (px) => {
								drawMark(ctx, ad.mark, px + s / 2, at, s, ad.accent);
							},
						},
					];
		const nameOf = (caps: number, at = mid) =>
			wordsPiece(ctx, ad.text, at, caps, name, ad.fg);
		const subOf = (caps: number, at = mid) =>
			wordsPiece(ctx, ad.sub ?? "", at, caps, small, ad.accent);
		// (As big as `most`, or as the room across lets it be.)
		const fit = (most: number, room: number, wide: (caps: number) => number) =>
			Math.min(most, (most * room) / Math.max(1, wide(most)));
		const lockup = (caps: number, at = mid) =>
			sideBySide(caps * 0.42, [...markOf(caps * 1.45, at), nameOf(caps, at)]);
		if (long) {
			const caps = fit(h * 0.5, w * 0.9, (c) => lockup(c).wide);
			along(w, h * 0.8, lockup(caps), ad.sub ? subOf(h * 0.3) : undefined);
		} else if (w > h * SQUARE || ad.mark === "none") {
			const caps = fit(
				h * (ad.sub ? 0.34 : 0.42),
				w * 0.88,
				(c) => lockup(c).wide,
			);
			centered(w, lockup(caps, ad.sub ? h * 0.4 : mid));
			if (ad.sub) {
				const sub = fit(h * 0.16, w * 0.8, (c) => subOf(c).wide);
				centered(w, subOf(sub, h * 0.76));
			}
		} else {
			// The mark over the name, what it is under it.
			const s = h * 0.36;
			drawMark(ctx, ad.mark, w / 2, h * 0.28, s, ad.accent);
			const caps = fit(h * 0.2, w * 0.84, (c) => nameOf(c).wide);
			centered(w, nameOf(caps, h * 0.63));
			if (ad.sub) {
				const sub = fit(h * 0.075, w * 0.8, (c) => subOf(c).wide);
				centered(w, subOf(sub, h * 0.83));
			}
		}
		ctx.restore();
	});
};
