import * as z from "zod";

// THE REAL GAME BALL, FROM REAL TEAM INFO: the balls a Real Team Info file
// lists beside its teams, as "ball", by the season each came in - a
// season's holding from that season until the next one listed. Each: its
// print, a picture of the printed side seen square on (square, the ball's
// outline touching its four sides, the rest see-through - see
// court3d/gameBall.ts printLevels); and its leather, if not the game's own
// for that season. Put on in a real players league as its teams' looks are
// (see applyRealBalls in worker/util/realBall.ts); the 3D game draws a
// game's ball as the league has it for that game's season.
//
//   "ball": {
//     "1984": { "print": "https://...", "leather": "#a0522a" },
//     "2022": { "print": "https://..." }
//   }
//
// Its pictures are links only (https://...): a league keeps them by link.

export type RealBall = {
	print?: string;
	leather?: string;
};

export type RealBalls = Record<string, RealBall>;

const LINK = /^https?:\/\/\S{1,2000}$/;
const SEASON = /^\d{4}$/;
const HEX = /^#[\da-f]{6}$/i;

export const realBallsSchema = z.record(
	z.string().regex(SEASON, { message: "ball: a season is a year." }),
	z
		.object({
			print: z
				.string()
				.refine((url) => LINK.test(url), {
					message: "ball: its print should be a link (https://...).",
				})
				.exactOptional(),
			leather: z
				.string()
				.regex(HEX, { message: 'ball: its leather is a color, "#rrggbb".' })
				.exactOptional(),
		})
		.strict(),
);

// The ball of a season: the last one listed from that season or before
// (none before the first: the game's own).
export const realBallOf = (
	balls: RealBalls | undefined,
	season: number,
): RealBall | undefined => {
	let at: number | undefined;
	for (const key of Object.keys(balls ?? {})) {
		const s = Number(key);
		if (s <= season && (at === undefined || s > at)) {
			at = s;
		}
	}
	return at === undefined ? undefined : balls![String(at)];
};

// A ball's leather as the game's colors, or undefined if it lists none.
export const leatherRgb = (
	hex: string | undefined,
): [number, number, number] | undefined => {
	if (!hex || !HEX.test(hex)) {
		return undefined;
	}
	const n = Number.parseInt(hex.slice(1), 16);
	return [(n >> 16) & 0xff, (n >> 8) & 0xff, n & 0xff];
};
