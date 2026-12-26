import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd } from "./arenaAds.ts";
import { type PicPen } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";

// THE COLISEUM'S BOARDS at Richfield, outside Cleveland: lamps on the band between
// its two floors of boxes at first, a cube with a color screen on each face later.
// (Built in tools/court3d-arena/scoreboard.py: build_richfield.)
//   Its team's signs, in order: `overs` the two at either end of the lamps; the two
// along the head of each face of the cube.

const BLACK = "#08090a";
const RED = "#ff4a26";
const GREEN = "#3fe07a";
const AMBER = "#ffbe6a";
const LIT = "#f1ede2";

// ---- the lamps along the boxes ---------------------------------------------------------

// Off film of 1976. (Feet from its middle, feet up from its foot.)
const LAMPS_HALF = 12.6;
const LAMPS_CLOCK: Clock = {
	half: LAMPS_HALF,
	x: 0.3,
	z: 2.75,
	w: 6.2,
	h: 1.9,
	color: AMBER,
};
const paintLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits } = onFace(ctx, w, h, LAMPS_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		drawDots(
			ctx,
			name,
			...at(n ? 7.4 : -7.9, 4.7),
			dotStep(name, 8 * ft, (1.2 * ft) / 7),
			GREEN,
		);
		digits(live?.score?.[k], "888", n ? 7.9 : -7.4, 1.85, 1.9, RED);
	}
	// (A red lamp over the clock.)
	ctx.fillStyle = RED;
	ctx.beginPath();
	ctx.arc(...at(1.4, 4.4), 0.33 * ft, 0, 2 * Math.PI);
	ctx.fill();
	paintClock(LAMPS_CLOCK, live)(ctx, w, h);
};

// ---- the cube --------------------------------------------------------------------------

// Off one still of 1986, small: two lit signs along the head, a red light between
// them, the screen's band of words on one color, dark columns either side of it with
// a small lit plate low on each, a red light in the middle of the tier under it. (What
// the columns' numbers and the red lights say is ours.)
const FACE_HALF = 11.6;
const SCREEN = 7.1;
const paintFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	signs: ArenaAd[],
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, FACE_HALF);
	const box = (
		x0: number,
		z1: number,
		x1: number,
		z0: number,
		color: string,
	) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		ctx.fillStyle = color;
		ctx.fillRect(a, b, c - a, d - b);
	};
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, x] of [-6.3, 6.3].entries()) {
		const ad = signs[n];
		box(x - 4.7, 13.85, x + 4.7, 12.15, ad?.bg ?? LIT);
		if (ad) {
			fitText(ctx, ad.text, ...at(x, 13), 1.5 * ft, 8.8 * ft, ad.fg, {
				face: "grotesque",
			});
		}
	}
	digits(periodOf(live), "8", 0, 12.98, 1.25, RED);
	const home = teams.host ?? teams.home;
	box(-SCREEN, 11.5, SCREEN, 0.6, home?.colors?.[0] || "#1f9a55");
	box(-SCREEN, 8.0, SCREEN, 4.1, home?.colors?.[1] || "#e8c34a");
	box(-SCREEN, 7.7, SCREEN, 4.4, "#101216");
	fitText(
		ctx,
		nameOf(home, "WELCOME"),
		...at(0, 6.05),
		3.4 * ft,
		13.2 * ft,
		LIT,
		{ face: "condensed" },
	);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 9.35 : -9.35;
		digits(live?.score?.[k], "888", x, 8.7, 1.9, AMBER);
		word("FOULS", x, 6.3, 0.5, 2.4, "#c9c7bf");
		digits(live?.fouls?.[k], "88", x, 4.8, 1.5, AMBER);
		box(x - 2, 2.9, x + 2, 1.9, LIT);
		word(name, x, 2.4, 0.62, 3.6, "#1a1b1e");
	}
};
const FOOT_HALF = 10.8;
const FOOT_CLOCK: Clock = {
	half: FOOT_HALF,
	x: 0,
	z: 1.7,
	w: 6.4,
	h: 2.5,
	color: RED,
};
const paintFoot = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const { at, ft } = onFace(ctx, w, h, FOOT_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const x of [-7.2, 7.2]) {
		ctx.fillStyle = LIT;
		const [a, b] = at(x - 2.4, 2.4);
		ctx.fillRect(a, b, 4.8 * ft, 1.4 * ft);
	}
	paintClock(FOOT_CLOCK, live)(ctx, w, h);
};

// ---- which of them a region is ---------------------------------------------------------

export const richfieldBoardPicture = (
	name: string,
	teams: JumboTeams,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const overs = (teams.painted?.own && teams.painted.overs) || [];
	switch (name) {
		case "richfieldLamps":
			return clockFace(name, LAMPS_CLOCK, live, (ctx, w, h) =>
				paintLamps(ctx, w, h, teams, live),
			);
		case "richfieldSignA":
			return lit(name, overs[0], LIT);
		case "richfieldSignB":
			return lit(name, overs[1], LIT);
		case "richfieldFace":
			return {
				key: `${name}|${live?.score?.join("-") ?? ""}|${live?.fouls?.join("-") ?? ""}|${periodOf(live)}`,
				paint: (ctx, w, h) => paintFace(ctx, w, h, teams, live, overs),
			};
		case "richfieldFoot":
			return clockFace(name, FOOT_CLOCK, live, (ctx, w, h) =>
				paintFoot(ctx, w, h, live),
			);
	}
	return undefined;
};
