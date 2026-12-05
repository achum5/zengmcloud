import { schoolTid } from "../../../common/college.ts";
import { decodeBoxPlayer } from "../../../common/collegeBox.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
} from "../../../common/collegeTypes.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
import type { PlayerFeatWithoutKey } from "../../../common/types.ts";

// STATISTICAL FEATS at the college level (the Statistical Feats page): the
// pros' marks (checkStatisticalFeat.basketball.ts) - a triple double, a 5x5,
// 50 points, 25 rebounds, 20 assists, 10 steals, blocks or threes - scaled
// to a 40 minute game as BBGM scales them for any shorter game. Kept in
// their own store (collegeFeats) as they're played, so they last after the
// box scores are gone, and in slim box score leagues too.

const COLLEGE_GAME_LENGTH = 40;
export const COLLEGE_NUM_PERIODS = 2;

// BBGM's helpers.quarterLengthFactor for a college game.
export const COLLEGE_FEAT_FACTOR = Math.sqrt(
	COLLEGE_GAME_LENGTH /
		(defaultGameAttributes.numPeriods * defaultGameAttributes.quarterLength),
);

type Line = Record<
	"pts" | "orb" | "drb" | "ast" | "stl" | "blk" | "tp",
	number
>;

// The same tests as checkStatisticalFeat.basketball.ts.
export const isCollegeFeat = (s: Line) => {
	const TEN = COLLEGE_FEAT_FACTOR * 10;
	const FIVE = COLLEGE_FEAT_FACTOR * 5;
	const TWENTY = COLLEGE_FEAT_FACTOR * 20;
	const TWENTY_FIVE = COLLEGE_FEAT_FACTOR * 25;
	const FIFTY = COLLEGE_FEAT_FACTOR * 50;
	const trb = s.orb + s.drb;

	const doubles = [s.pts, trb, s.ast, s.stl, s.blk].filter(
		(value) => value >= TEN,
	).length;
	if (doubles >= 3) {
		return true;
	}
	if (
		s.pts >= FIVE &&
		trb >= FIVE &&
		s.ast >= FIVE &&
		s.stl >= FIVE &&
		s.blk >= FIVE
	) {
		return true;
	}
	return (
		s.pts >= FIFTY ||
		trb >= TWENTY_FIVE ||
		s.ast >= TWENTY ||
		s.stl >= TEN ||
		s.blk >= TEN ||
		s.tp >= TEN
	);
};

// A played game's feats. The game's teams need their players' lines (a slim
// box score is given them before they're dropped).
export const collegeFeatsOf = (game: CollegeGame): PlayerFeatWithoutKey[] => {
	const feats: PlayerFeatWithoutKey[] = [];
	for (const [i, t] of game.teams.entries()) {
		const opp = game.teams[1 - i]!;
		for (const row of t.players ?? []) {
			const line = decodeBoxPlayer(row);
			if (line.min <= 0 || !isCollegeFeat(line)) {
				continue;
			}
			const { pid, name, pos, injury, ...stats } = line;
			feats.push({
				pid,
				name,
				pos,
				season: game.season,
				tid: schoolTid(t.sid),
				oppTid: schoolTid(opp.sid),
				playoffs: COLLEGE_POSTSEASON_KINDS.has(game.kind),
				gid: game.gid,
				stats,
				result: t.pts > opp.pts ? "W" : "L",
				score: `${t.pts}-${opp.pts}`,
				overtimes: game.overtimes,
				numPeriods: COLLEGE_NUM_PERIODS,
			});
		}
	}
	return feats;
};
