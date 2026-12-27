import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
	COLLEGE_SAVE_REPLAYS_SECOND,
	SAVE_STORIES_ALL,
} from "../../../common/constants.ts";
import type { CollegeGameKind } from "../../../common/collegeTypes.ts";
import { g } from "../../util/index.ts";
import { gameProspectRank, prospectSchoolRanks } from "./prospects.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";

// AUTO-SAVE REPLAYS for college games (League Settings, the college box
// beside the pro one), as game/play.ts does for the pros' saveReplaysTids:
// a game that will be kept gets its play-by-play generated, and is saved
// as a rewatchable replay after it's played. AUTO-SAVE STORIES the same way,
// for the games not on their night's recap (recapReels.ts), cut to their
// story once they're played (sim.ts).

const KIND_RULE: Partial<Record<CollegeGameKind, number>> = {
	confTourney: COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	ncaa: COLLEGE_SAVE_REPLAYS_NATIONAL,
	nit: COLLEGE_SAVE_REPLAYS_SECOND,
	event: COLLEGE_SAVE_REPLAYS_EVENTS,
};

// The picks, and with top prospects' games picked, how many and each
// school's best prospect's place (prospects.ts).
export type CollegeReplayRules = ReadonlySet<number> & {
	prospects?: { top: number; ranks: ReadonlyMap<number, number> };
};

// (day: the college day played, for the prospects' week.)
const rulesOf = async (
	day: number,
	tids: readonly number[],
	prospectsTop: number,
): Promise<CollegeReplayRules> => {
	// (None of College History's seasons, which nobody watched.)
	const rules: CollegeReplayRules = new Set(inCollegeHistory() ? [] : tids);
	if (rules.has(COLLEGE_SAVE_REPLAYS_PROSPECTS)) {
		rules.prospects = {
			top: prospectsTop,
			ranks: await prospectSchoolRanks(day),
		};
	}
	return rules;
};

export const collegeReplayRules = (day: number) =>
	rulesOf(
		day,
		g.get("collegeSaveReplaysTids") ?? [],
		g.get("collegeSaveReplaysProspects") ?? 10,
	);

export const collegeStoryRules = (day: number) =>
	rulesOf(
		day,
		g.get("collegeSaveStoriesTids") ?? [],
		g.get("collegeSaveStoriesProspects") ?? 10,
	);

type Game = { kind: CollegeGameKind; homeTid: number; awayTid: number };

// Kept whatever happens in it: every game is, one of its schools, its kind,
// or one of its schools has a top prospect.
export const collegeReplayPicked = (rules: CollegeReplayRules, game: Game) => {
	const kindRule = KIND_RULE[game.kind];
	if (
		rules.has(SAVE_STORIES_ALL) ||
		rules.has(game.homeTid) ||
		rules.has(game.awayTid) ||
		(kindRule !== undefined && rules.has(kindRule))
	) {
		return true;
	}
	if (rules.prospects) {
		const rank = gameProspectRank(rules.prospects.ranks, game);
		return rank !== undefined && rank <= rules.prospects.top;
	}
	return false;
};

// Played with every play kept: the picked games, and with feats & game
// winners on, every game (only known once it's played - the price of that
// one, as for the pros).
export const collegeReplayPlays = (rules: CollegeReplayRules, game: Game) =>
	rules.has(COLLEGE_SAVE_REPLAYS_DRAMATIC) || collegeReplayPicked(rules, game);

// Saved once played: picked, or a statistical feat (the Statistical Feats
// page's, collegeLevel/feats.ts) or a shot that won it, tied it or forced
// overtime.
export const collegeReplayKept = (
	rules: CollegeReplayRules,
	game: Game,
	played: { feats: number; clutchPlays: number },
) =>
	collegeReplayPicked(rules, game) ||
	(rules.has(COLLEGE_SAVE_REPLAYS_DRAMATIC) &&
		(played.feats > 0 || played.clutchPlays > 0));
