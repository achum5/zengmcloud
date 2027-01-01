import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";

// THE MIAMI ARENA'S BOARD: a cube, on each of its four sides a color screen under a lit
// sign, a strip, the score between two columns of the men's numbers in lamps, two signs
// along its foot; signs along the upper deck's front, a line of lamps at each end.
// (Built in tools/court3d-arena/scoreboard.py: build_miami.)
//   Its team's signs, in order: `overs` over the screens toward the sides, over those
// toward the ends; `unders` the strips under the screens the same, then the foot's two,
// left and right; `ribbon` the front's along the sides, from the middle out, then the
// ends'.

const BLACK = "#08090b";
const CASE = "#3a3b40";
const PLATE = "#f1ede0";
const RED = "#ff4a2a";
const AMBER = "#ffc85a";
const BARE = "#e6e2d8";

// (Feet from its middle, feet up from its foot.)
const HALF = 8.8;
const SCREEN = { half: 6.6, z0: 0.35, z1: 8.05 };

const paintScreen = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	const { at, ft } = onFace(ctx, w, h, HALF);
	ctx.fillStyle = CASE;
	ctx.fillRect(0, 0, w, h);
	const { half, z0, z1 } = SCREEN;
	ctx.fillStyle = "#2b2e35";
	ctx.fillRect(...at(-half, z1), 2 * half * ft, (z1 - z0) * ft);
	const mid = at(0, (z0 + z1) / 2);
	if (logo) {
		drawLogo(ctx, logo, ...mid, 0.88 * (z1 - z0) * ft);
	} else {
		fitText(
			ctx,
			nameOf(teams.host ?? teams.home, "WELCOME"),
			...mid,
			2.5 * ft,
			12 * ft,
			PLATE,
			{ face: "condensed" },
		);
	}
};

// Off film of 1990, 1997 and 1999: the clock at the head, a plate with a name over each
// score, the period between them, the fouls under it; down either side the men's.
const CLOCK: Clock = {
	half: HALF,
	x: 0,
	z: 6.85,
	w: 4.4,
	h: 1.25,
	color: AMBER,
};
const paintLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	word("PERIOD", 0, 4.9, 0.45, 1.5, PLATE);
	digits(periodOf(live), "8", 0, 4.0, 1.1, AMBER);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n ? 1 : -1;
		const x = 2.55 * s;
		ctx.fillStyle = PLATE;
		ctx.fillRect(...at(x - 1.75, 6.0), 3.5 * ft, 0.85 * ft);
		word(name, x, 5.57, 0.62, 3.2, "#1a1b1f");
		digits(live?.score?.[k], "888", x, 4.0, 1.9, AMBER);
		word("FOULS", x, 2.1, 0.45, 2.2, PLATE);
		digits(live?.fouls?.[k], "88", x, 1.15, 1.15, RED);
		const col = 6.6 * s;
		for (const [label, dx] of [
			["NO", -1.35],
			["FL", 0.05],
			["PTS", 1.3],
		] as const) {
			word(label, col + dx, 7.15, 0.42, 1.2, PLATE);
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = 6.1 - row * 1.22;
			digits(man.no, "88", col - 1.35, z, 0.85, AMBER);
			digits(man.pf, "8", col + 0.05, z, 0.85, RED);
			digits(man.pts, "88", col + 1.3, z, 0.85, AMBER);
		}
	}
	paintClock(CLOCK, live)(ctx, w, h);
};

// The score in lamps along each end's front.
const paintLine = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const text = `${name} ${live?.score?.[k] ?? ""}`.trim();
		const step = dotStep(text, 0.44 * w, h / 9);
		drawDots(ctx, text, (n ? 0.75 : 0.25) * w, h / 2 - 3.5 * step, step, RED);
	}
};

// Which of its team's signs each of them is.
const SIGNS: Record<string, readonly ["overs" | "unders" | "ribbon", number]> =
	{
		miaHeadA: ["overs", 0],
		miaHeadB: ["overs", 1],
		miaStripA: ["unders", 0],
		miaStripB: ["unders", 1],
		miaFootA: ["unders", 2],
		miaFootB: ["unders", 3],
		miaSideA: ["ribbon", 0],
		miaSideB: ["ribbon", 1],
		miaSideC: ["ribbon", 2],
		miaEnd: ["ribbon", 3],
	};

export const miamiBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const named = `${nameOf(teams.home, "")}|${nameOf(teams.away, "")}`;
	switch (name) {
		case "miaScreen":
			return {
				key: `${name}|${!!logo}|${nameOf(teams.host ?? teams.home, "")}`,
				paint: (ctx, w, h) => paintScreen(ctx, w, h, teams, logo),
			};
		case "miaLamps":
			return clockFace(
				name,
				CLOCK,
				live,
				(ctx, w, h) => paintLamps(ctx, w, h, teams, live),
				named,
			);
		case "miaLine":
			return {
				key: `${name}|${live?.score?.join("-") ?? ""}|${named}`,
				paint: (ctx, w, h) => paintLine(ctx, w, h, teams, live),
			};
		default: {
			const sign = SIGNS[name];
			if (!sign) {
				return undefined;
			}
			const [kind, i] = sign;
			// (On the board only a team's own; along the front whatever there is.)
			const own = kind === "ribbon" || teams.painted?.own;
			return lit(name, own ? teams.painted?.[kind][i] : undefined, BARE);
		}
	}
};
