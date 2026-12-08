import { sidOfTid } from "../../../common/college.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
	type CollegeGameKind,
} from "../../../common/collegeTypes.ts";
import type { PlayerFeatWithoutKey } from "../../../common/types.ts";
import { g, logEvent } from "../../util/index.ts";
import checkStatisticalFeatBasketball from "../player/checkStatisticalFeat.basketball.ts";
import type { FeatLevel } from "../player/checkStatisticalFeat.ts";
import { userSchoolTids } from "./shownSchool.ts";
import { schoolRanksNow } from "./ranks.ts";
import { COLLEGE_RULES, withCollegeRules } from "./sim.ts";

// STATISTICAL FEATS at the college level: the pros' own
// (player/checkStatisticalFeat.ts) - the same marks, scaled to a 40 minute
// game by BBGM's game length rule, kept in the same store (playerFeats,
// their tids schools') with the same news. Only the league's details are
// college's: its season, its postseason games, its schools' names.

export const COLLEGE_NUM_PERIODS = 2;

const schoolOf = (tid: number) => g.get("schoolInfoCache")?.[sidOfTid(tid)];

// A college game, as checkStatisticalFeat reads it.
export const collegeFeatLevel = (
	season: number,
	kind: CollegeGameKind,
): FeatLevel => {
	const mine = userSchoolTids();
	// (Each school's rank going in: the latest poll's, as the game keeps.)
	const ranks = schoolRanksNow();
	return {
		season,
		playoffs: COLLEGE_POSTSEASON_KINDS.has(kind),
		numPeriods: COLLEGE_RULES.numPeriods ?? COLLEGE_NUM_PERIODS,
		withRules: withCollegeRules,
		teamUrlPart: (tid) => {
			const s = schoolOf(tid);
			return s ? `${s.abbrev}_${tid}` : "special";
		},
		teamName: (tid) => {
			const s = schoolOf(tid);
			if (!s) {
				return "???";
			}
			const rank = ranks.get(sidOfTid(tid));
			return `${rank !== undefined ? `No. ${rank} ` : ""}${s.region} ${s.name}`;
		},
		// Your school's pop up on the college side, as a pro team's feats do
		// on the pro side.
		logEvent: async (event) => {
			await logEvent({
				...event,
				showNotification: event.tids.some((tid) => mine.has(tid)),
			});
		},
	};
};

// A college box score's feats by the same marks (for a save from before
// they were kept as they're played: the version 89 upgrade).
export const featsOfCollegeBoxScore = (
	game: CollegeGame,
): PlayerFeatWithoutKey[] => {
	const playoffs = COLLEGE_POSTSEASON_KINDS.has(game.kind);
	const feats: PlayerFeatWithoutKey[] = [];
	for (const [i, t] of game.teams.entries()) {
		const opp = game.teams[1 - i]!;
		for (const line of t.players ?? []) {
			if (!((line.min ?? 0) > 0)) {
				continue;
			}
			const stat = line as unknown as Record<string, number>;
			const { feats: found } = withCollegeRules(() =>
				checkStatisticalFeatBasketball(
					{ stat } as Parameters<typeof checkStatisticalFeatBasketball>[0],
					undefined,
					playoffs,
				),
			);
			if (!found) {
				continue;
			}
			feats.push({
				pid: line.pid,
				name: line.name,
				pos: line.pos,
				season: game.season,
				tid: t.tid,
				oppTid: opp.tid,
				playoffs,
				gid: game.gid,
				stats: stat,
				result: t.pts > opp.pts ? "W" : "L",
				score: `${t.pts}-${opp.pts}`,
				overtimes: game.overtimes,
				numPeriods: COLLEGE_NUM_PERIODS,
			});
		}
	}
	return feats;
};
