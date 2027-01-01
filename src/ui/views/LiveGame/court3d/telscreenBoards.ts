import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, onFace, paintClock } from "./keyBoards.ts";

// THE CAPITAL CENTRE'S TELSCREEN, in Landover: a picture thrown on each of its four
// sides, the score in bulbs under them over a lit sign, a row of signs over the right
// end. (Built in tools/court3d-arena/scoreboard.py: build_telscreen.)
//   Its team's signs, in order: `unders` the lit one under the score and the name
// under the picture; `overs` the row's, from the left.

const BLACK = "#0a0b0d";
const WHITE = "#f1f0ea";
const RED = "#ff4a24";
const AMBER = "#ffb45c";
const LIT = "#eef1ee";
const PALE = "#cfe0e6";

// ---- the picture -----------------------------------------------------------------------

// Off a photo of the empty hall. (Feet from its middle, feet up from its foot.)
const FACE_HALF = 10.6;
const paintFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	name: ArenaAd | undefined,
) => {
	const { at, ft } = onFace(ctx, w, h, FACE_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const [x, y] = at(-8, 15.9);
	const [pw, ph] = [16 * ft, 12.7 * ft];
	// (Thrown on it from behind: pale even where it is dark, dimmer at its edges.)
	const glow = ctx.createRadialGradient(
		x + pw / 2,
		y + ph / 2,
		ph * 0.1,
		x + pw / 2,
		y + ph / 2,
		pw * 0.65,
	);
	glow.addColorStop(0, "#7d9db2");
	glow.addColorStop(1, "#46647c");
	ctx.fillStyle = glow;
	ctx.fillRect(x, y, pw, ph);
	const home = teams.host ?? teams.home;
	if (logo) {
		drawLogo(ctx, logo, x + pw / 2, y + ph / 2, 0.8 * ph);
	} else {
		fitText(
			ctx,
			nameOf(home, "WELCOME"),
			x + pw / 2,
			y + ph / 2,
			0.3 * ph,
			0.86 * pw,
			WHITE,
			{ face: "condensed" },
		);
	}
	if (name) {
		const [a, b] = at(-6.2, 2.7);
		paintAd(ctx, a, b, 12.4 * ft, 1.9 * ft, name);
	}
};

// ---- the score -------------------------------------------------------------------------

// Off a still of the 1970s.
const SCORE_HALF = 7.6;
const CLOCK: Clock = {
	half: SCORE_HALF,
	x: -0.45,
	z: 4.7,
	w: 3.9,
	h: 1.3,
	color: RED,
	bulbs: true,
};
const paintScore = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	ad: ArenaAd | undefined,
) => {
	const { at, ft, digits } = onFace(ctx, w, h, SCORE_HALF);
	ctx.fillStyle = PALE;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = BLACK;
	ctx.beginPath();
	ctx.roundRect(0.12 * ft, 0.12 * ft, w - 0.24 * ft, h - 0.24 * ft, 0.8 * ft);
	ctx.fill();
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 4.4 : -4.3;
		const step = dotStep(name, 5.4 * ft, (1.0 * ft) / 7);
		const [px, py] = at(x, 7.55);
		drawDots(ctx, name, px, py - 3.5 * step, step, AMBER);
		digits(live?.score?.[k], "888", x, 6.1, 1.35, RED);
	}
	digits(periodOf(live), "8", 4.4, 4.65, 1.15, RED);
	const [a, b] = at(-5.6, 3.65);
	const [aw, ah] = [11.2 * ft, 2.75 * ft];
	ctx.fillStyle = LIT;
	ctx.fillRect(a, b, aw, ah);
	if (ad) {
		// (The name on its color, what it says beside it, dark on lit white.)
		const { sub, ...name } = ad;
		const cut = sub ? 0.35 * aw : aw;
		paintAd(ctx, a, b, cut, ah, name);
		if (sub) {
			paintAd(ctx, a + cut, b, aw - cut, ah, {
				text: sub,
				bg: LIT,
				bg2: LIT,
				fg: BLACK,
				accent: BLACK,
				mark: "none",
			});
		}
	}
	paintClock(CLOCK, live)(ctx, w, h);
};

// ---- the row over the right end --------------------------------------------------------

// Off the same photo. (Feet along it from its left: from, to; the score's window
// between the fourth and the fifth.)
const ROW = [
	[0.4, 16.3],
	[16.7, 33],
	[40.2, 53.4],
	[68.7, 73.8],
	[74.4, 93.6],
] as const;
const ROW_SCORE = [54, 68] as const;
const paintRow = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	signs: (ArenaAd | undefined)[],
) => {
	const ft = w / 94;
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [i, [a, b]] of ROW.entries()) {
		const ad = signs[i];
		const box = [a * ft, 0.3 * ft, (b - a) * ft, h - 0.6 * ft] as const;
		ctx.fillStyle = ad ? LIT : "#9fb0b4";
		ctx.fillRect(...box);
		if (ad) {
			paintAd(ctx, ...box, ad);
		}
	}
	const [a, b] = ROW_SCORE;
	const { digits } = onFace(ctx, w, h, 47);
	for (const [n, [k]] of sidesOf(teams).entries()) {
		digits(
			live?.score?.[k],
			"888",
			(a + b) / 2 - 47 + (n ? 3.6 : -3.6),
			3.2,
			2.6,
			AMBER,
		);
	}
};

// ---- which of them a region is ---------------------------------------------------------

export const telscreenBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { own = false, overs = [], unders = [] } = teams.painted ?? {};
	const mark = (ad: ArenaAd | undefined) => `${ad?.text ?? ""}${!!ad?.picture}`;
	switch (name) {
		case "telFace": {
			const sign = own ? unders[1] : undefined;
			return {
				key: `${name}|${!!logo}|${mark(sign)}`,
				paint: (ctx, w, h) => paintFace(ctx, w, h, teams, logo, sign),
			};
		}
		case "telScore":
			return clockFace(
				name,
				CLOCK,
				live,
				(ctx, w, h) => paintScore(ctx, w, h, teams, live, unders[0]),
				mark(unders[0]),
			);
		case "telRow":
			return {
				key: `${name}|${overs.map(mark).join()}|${live?.score?.join("-") ?? ""}`,
				paint: (ctx, w, h) => paintRow(ctx, w, h, teams, live, overs),
			};
	}
};
