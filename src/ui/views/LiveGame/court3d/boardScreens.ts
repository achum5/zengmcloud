import type { ArenaTeam, BoardScreen } from "./arena.ts";
import { adFaces, adOf, type ArenaAd, paintAd } from "./arenaAds.ts";
import {
	type BoardFace,
	along,
	houseFace,
	inkOn,
	inPanels,
	type Letters,
	lettersWide,
	luminance,
	meterPiece,
	onBlack,
	type Piece,
	picturePiece,
	sideBySide,
	strokesPiece,
	teamGround,
	wordsPiece,
} from "./boardArt.ts";
import type { PicCanvas, PicPen } from "./canvases.ts";
import type { OldFronts } from "./bowlData.ts";
import { cutPaint } from "./cut.ts";
import { ledColor } from "./screenLight.ts";

// WHAT EACH LONG BOARD SHOWS - the table, the walls round the floor, the
// ribbons, the ring under the board over center court - for each of the
// building's cues (see scene.ts boardAt), any length and height.

// Whose building it is: its team (a neutral floor's, the event), the logo
// once loaded, and its sponsors.
export type BoardsOf = {
	home: ArenaTeam | undefined;
	logo?: PicCanvas;
	ads?: ArenaAd[];
	// The sponsors with a plate at an end of the scorer's table: the left,
	// the right.
	plates?: ArenaAd[];
	// A building from before there were screens: its boards painted signs, up
	// for the whole game (see bowlData.ts ArenaBowl.painted).
	old?: boolean;
	// (And its balcony's fronts: see OldFronts.)
	fronts?: OldFronts;
	// (The signs its team has on its table and along those: see AdPlan.painted.)
	signs?: { table: ArenaAd[]; ribbon: ArenaAd[] };
};

// The faces its boards are lettered in: to be in before they are painted.
export const facesOnBoards = (
	home: BoardsOf["home"],
	ads: ArenaAd[],
): BoardFace[] => [...new Set([houseFace(home), ...ads.flatMap(adFaces)])];

// How high the capitals are, of the board: as on the real ones.
const CAPS = 0.5;
const SHOUT_CAPS = 0.56;
// The least room between one thing on the board and the next, of its height.
const GAP = 0.8;

const SHOUTS: Partial<Record<BoardScreen, string>> = {
	three: "THREE!",
	dunk: "SLAM DUNK!",
	andOne: "AND ONE!",
	block: "REJECTED!",
};

export const paintStrip = (
	ctx: PicPen,
	w: number,
	h: number,
	asked: BoardScreen,
	{ home, logo, ads }: BoardsOf,
) => {
	const sponsor = adOf(ads, asked);
	if (sponsor) {
		paintAd(ctx, 0, 0, w, h, sponsor);
		return;
	}
	// (A neutral floor's boards: the event and its city, whatever the cue.)
	const screen: BoardScreen =
		asked.startsWith("ad") || home?.neutral ? "name" : asked;
	// (Their colors as a board's lamps give them off: see screenLight.ts.)
	const c0 = ledColor(home?.colors?.[0] || "#8c1d40");
	const c1 = ledColor(home?.colors?.[1] || "#f2c14e");
	const ink = inkOn(c0);
	// The second color where it reads on the first, else the lettering's.
	const accent = Math.abs(luminance(c1) - luminance(c0)) < 0.25 ? ink : c1;
	const name = (home?.name || home?.abbrev || "").toUpperCase();
	const region = (home?.region || "").toUpperCase();
	const l: Letters = { face: houseFace(home) };
	const mid = h / 2;
	// (Words too long for the board, smaller.)
	const fitted = (text: string, share: number, letters = l, room = w * 0.92) =>
		Math.min(
			share * h,
			(share * h * room) /
				Math.max(1, lettersWide(ctx, text, share * h, letters)),
		);
	const words = (text: string, color: string, share = CAPS, letters = l) =>
		wordsPiece(ctx, text, mid, fitted(text, share, letters), letters, color);
	const mark = logo && picturePiece(ctx, logo, mid, h * 0.9);
	const ground = () => teamGround(ctx, w, h, c0, home?.abbrev ?? name);
	const gap = h * GAP;

	switch (screen) {
		case "letsGo":
			ground();
			along(
				w,
				gap,
				words(`LET'S GO ${name}`, ink),
				mark ?? strokesPiece(ctx, mid, h * CAPS, accent),
			);
			return;
		case "noise":
			ground();
			along(
				w,
				gap,
				words("MAKE SOME NOISE", ink),
				meterPiece(ctx, h, 9, [accent, ink]),
			);
			return;
		case "defense":
		case "defense2":
		case "win":
		case "three":
		case "dunk":
		case "andOne":
		case "block": {
			const word =
				SHOUTS[screen] ?? (screen === "win" ? `${name} WIN` : "DEFENSE");
			const slant: Letters = { ...l, italic: true };
			const caps = fitted(word, SHOUT_CAPS, slant);
			// (DEFENSE on its beat: the two colors change places.)
			const turn = screen === "defense2" ? 1 : 0;
			const dark = "#0b0c10";
			const other = screen === "defense" || turn ? dark : c1;
			const bright = onBlack(c1, c0);
			inPanels(
				ctx,
				w,
				h,
				gap * 1.6,
				lettersWide(ctx, word, caps, slant),
				(i) => {
					const on = (i + turn) % 2 === 0;
					const bg = on ? c0 : other;
					const color = on ? ink : bg === dark ? bright : inkOn(bg);
					return {
						ground: bg,
						piece: wordsPiece(ctx, word, mid, caps, slant, color),
					};
				},
			);
			return;
		}
		default: {
			// The team: its logo and name, and between, where it is from.
			ground();
			const named: Piece = mark
				? sideBySide(h * 0.28, [mark, words(name, ink, CAPS, l)])
				: words(name, ink);
			const from =
				region && region !== name ? words(region, accent) : undefined;
			along(w, gap, named, from);
		}
	}
};

// AN OLD BUILDING'S BOARDS, painted: along a balcony the signs of its sponsors
// one beside the next, a dark gap between, as dark as the front they are on is
// (a strip of screen gives off its own light: see screenLight.ts).
const SIGN_LONG = 8;
const TABLE_SIGN_LONG = 6;
// (Lit ones stand apart: how much of the front between two is dark.)
const LIT_APART = 0.25;
const SIGN_DARK = "rgba(0, 0, 0, 0.25)";
export const paintSigns = (
	ctx: PicPen,
	w: number,
	h: number,
	{ ads = [] }: BoardsOf,
	{ lit = false, long = SIGN_LONG, dark = 0 } = {},
) => {
	ctx.fillStyle = "#191a1d";
	ctx.fillRect(0, 0, w, h);
	const n = Math.max(1, Math.round(w / (h * long)));
	const each = w / n;
	const edge = h * 0.06;
	const side = edge + (each * dark) / 2;
	for (let i = 0; i < n && ads.length > 0; i++) {
		paintAd(
			ctx,
			i * each + side,
			edge,
			each - 2 * side,
			h - 2 * edge,
			ads[i % ads.length]!,
		);
	}
	if (!lit) {
		ctx.fillStyle = SIGN_DARK;
		ctx.fillRect(0, 0, w, h);
	}
};
// (Whether that is a bare front, of a color: no signs or screens along it.)
export const bareFronts = (fronts: OldFronts | undefined): boolean =>
	!!fronts?.startsWith("#");
// (Along its balcony: those signs, or lit ones, or none.)
export const paintFronts = (
	ctx: PicPen,
	w: number,
	h: number,
	of: BoardsOf,
) => {
	if (of.fronts && bareFronts(of.fronts)) {
		ctx.fillStyle = of.fronts;
		ctx.fillRect(0, 0, w, h);
	} else {
		const own = of.signs?.ribbon ?? [];
		paintSigns(ctx, w, h, own.length > 0 ? { ...of, ads: own } : of, {
			lit: of.fronts === "lit",
			dark: of.fronts === "lit" ? LIT_APART : 0,
		});
	}
};
// Its scorer's table: the team's own signs for it, or a black cloth front edged
// in the team's color, its logo and its name on it.
export const paintTableFront = (
	ctx: PicPen,
	w: number,
	h: number,
	of: BoardsOf,
) => {
	const own = of.signs?.table ?? [];
	if (own.length > 0) {
		paintSigns(ctx, w, h, { ...of, ads: own }, { long: TABLE_SIGN_LONG });
	} else {
		paintClothFront(ctx, w, h, of);
	}
};
const paintClothFront = (
	ctx: PicPen,
	w: number,
	h: number,
	{ home, logo }: BoardsOf,
) => {
	const color = home?.colors?.[0] || "#8c1d40";
	ctx.fillStyle = color;
	ctx.fillRect(0, 0, w, h);
	const edge = h * 0.1;
	ctx.fillStyle = "#101114";
	ctx.fillRect(edge, edge, w - 2 * edge, h - 2 * edge);
	const l: Letters = { face: houseFace(home) };
	const name = `${home?.region ?? ""} ${home?.name ?? ""}`.trim().toUpperCase();
	const mark = logo && picturePiece(ctx, logo, h / 2, h * 0.68);
	const words = wordsPiece(ctx, name, h / 2, h * 0.3, l, "#e9e6dc");
	along(w, h * 3, mark ? sideBySide(h * 0.5, [mark, words]) : words);
	ctx.fillStyle = SIGN_DARK;
	ctx.fillRect(0, 0, w, h);
};

// THE RIBBON: laid out either side of the score along the middle of it, and
// under it - `score` of its length - so the score never covers half a word.
export const paintRibbon = (
	ctx: PicPen,
	w: number,
	h: number,
	screen: BoardScreen,
	of: BoardsOf,
	score: number,
) => {
	const side = (w - score) / 2;
	for (const [x, wide] of [
		[0, side],
		[side, score],
		[side + score, side],
	] as const) {
		cutPaint(ctx, { x, y: 0, w: wide, h }, (g) => {
			g.translate(x, 0);
			paintStrip(g, wide, h, screen, of);
		});
	}
};
