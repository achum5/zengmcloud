import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type PicCanvas } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import { type BoardPic, type JumboLive, type JumboTeams } from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";

// THE SALT PALACE'S BOARDS, in Salt Lake City: on the wall's middle at either end a
// square of lamps beside a panel of numbers, a strip of lit signs under both, long
// signs beside them. (Built in tools/court3d-arena/scoreboard.py: build_salt.)
//   Its team's signs, in order: `overs` the long ones, left and right of a board;
// `ribbon` the strip's four (or the ones it would have under it, by turns).

const BLACK = "#08090b";
const PLATE = "#f2eee2";
const INK = "#1a1b1f";
const RED = "#ff4326";
const AMBER = "#ffb02e";
const BARE = "#eef0ee";

// (Half how wide the numbers' panel is.)
const HALF = 6.55;
const CLOCK: Clock = { half: HALF, x: 0, z: 4.9, w: 5.6, h: 1.9, color: AMBER };

const numbers = (
	name: string,
	teams: JumboTeams,
	live: JumboLive | undefined,
): BoardPic =>
	clockFace(
		name,
		CLOCK,
		live,
		(ctx, w, h) => {
			const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
			ctx.fillStyle = BLACK;
			ctx.fillRect(0, 0, w, h);
			for (const [n, [k, side]] of sidesOf(teams).entries()) {
				const x = n ? 3.4 : -3.4;
				const [a, b] = at(x - 2.9, 11.3);
				ctx.fillStyle = PLATE;
				ctx.fillRect(a, b, 5.8 * ft, 1.3 * ft);
				word(side, x, 10.65, 0.85, 5.4, INK);
				digits(live?.score?.[k], "888", x, 8.0, 2.9, AMBER);
				word("FOULS", x * 1.25, 3.0, 0.7, 3.4, PLATE);
				digits(live?.fouls?.[k], "88", x * 1.25, 1.4, 1.7, RED);
			}
			word("PERIOD", 0, 3.0, 0.7, 3.4, PLATE);
			digits(periodOf(live), "8", 0, 1.4, 1.7, RED);
			paintClock(CLOCK, live)(ctx, w, h);
		},
		sidesOf(teams)
			.map(([, side]) => side)
			.join(),
	);

// Who plays, in lamps.
const lamps = (name: string, teams: JumboTeams): BoardPic => {
	const [home, away] = sidesOf(teams).map(([, side]) => side) as [
		string,
		string,
	];
	const town = nameOf(teams.home, "WELCOME", true);
	return {
		key: `${name}|${town}|${home}|${away}`,
		paint: (ctx, w, h) => {
			ctx.fillStyle = BLACK;
			ctx.fillRect(0, 0, w, h);
			for (const [text, at, tall] of [
				[town, 0.15, 0.12],
				[home, 0.38, 0.17],
				["VS", 0.62, 0.1],
				[away, 0.84, 0.17],
			] as const) {
				const step = dotStep(text, 0.9 * w, (tall * h) / 7);
				drawDots(ctx, text, w / 2, at * h - 3.5 * step, step, AMBER);
			}
		},
	};
};

// The strip of four under both, a line between each.
const strip = (name: string, teams: JumboTeams): BoardPic => {
	const ads = teams.painted?.ribbon.length
		? teams.painted.ribbon
		: (teams.painted?.unders ?? []);
	const own = [0, 1, 2, 3].map((i) =>
		lit(`${name}${i}`, ads[i % Math.max(1, ads.length)], BARE),
	);
	return {
		...own[0]!,
		key: own.map((pic) => pic.key).join("|"),
		paint: (ctx, w, h) => {
			ctx.fillStyle = BLACK;
			ctx.fillRect(0, 0, w, h);
			for (const [i, pic] of own.entries()) {
				ctx.save();
				ctx.translate((i * w) / 4 + 1, 1);
				pic.paint(ctx, w / 4 - 2, h - 2);
				ctx.restore();
			}
		},
	};
};

export const saltBoardPicture = (
	name: string,
	teams: JumboTeams,
	_logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const overs = teams.painted?.overs;
	switch (name) {
		case "saltLamps":
			return lamps(name, teams);
		case "saltScore":
			return numbers(name, teams, live);
		case "saltStrip":
			return strip(name, teams);
		case "saltSignA":
			return lit(name, overs?.[0], BARE);
		case "saltSignB":
			return lit(name, overs?.[1], BARE);
		default:
			return undefined;
	}
};
