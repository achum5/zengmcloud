import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_SECOND,
} from "../../../common/constants.ts";
import type { CollegeGameKind } from "../../../common/collegeTypes.ts";
import { g } from "../../util/index.ts";

// AUTO-SAVE REPLAYS for college games (League Settings, the college box
// beside the pro one), as game/play.ts does for the pros' saveReplaysTids:
// a game that will be kept gets its play-by-play generated, and is saved
// as a rewatchable replay after it's played.

const KIND_RULE: Partial<Record<CollegeGameKind, number>> = {
	confTourney: COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	ncaa: COLLEGE_SAVE_REPLAYS_NATIONAL,
	nit: COLLEGE_SAVE_REPLAYS_SECOND,
	event: COLLEGE_SAVE_REPLAYS_EVENTS,
};

export type CollegeReplayRules = ReadonlySet<number>;

export const collegeReplayRules = (): CollegeReplayRules =>
	new Set(g.get("collegeSaveReplaysTids") ?? []);

type Game = { kind: CollegeGameKind; homeTid: number; awayTid: number };

// Kept whatever happens in it: one of its schools is picked, or its kind.
export const collegeReplayPicked = (rules: CollegeReplayRules, game: Game) => {
	const kindRule = KIND_RULE[game.kind];
	return (
		rules.has(game.homeTid) ||
		rules.has(game.awayTid) ||
		(kindRule !== undefined && rules.has(kindRule))
	);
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
