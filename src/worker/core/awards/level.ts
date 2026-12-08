import {
	COLLEGE_GAME_LENGTH,
	type StatsLevel,
} from "../../../common/college.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
// (g and helpers directly, as processAwards.ts reads them: the util barrel
// is in an import cycle with the awards code.)
import g from "../../util/g.ts";
import helpers from "../../util/helpers.ts";
import { NUM_GAMES as COLLEGE_NUM_GAMES } from "../collegeLevel/schedule.ts";

// THE LEAGUE AN AWARDS RUN IS FOR. BBGM's awards (processAwards, doAwards)
// vote the pros' awards by default; level "college" votes the college
// level's (collegeLevel/awards.ts) the same way, over the schools: only what
// the league is differs - its season length and game length, its
// conferences, its players and teams (getPlayers.ts).

export type AwardsLevel = StatsLevel;

// helpers.quarterLengthFactor for the league's game (the college game's
// 40 minutes).
export const levelQuarterLengthFactor = (level: AwardsLevel) =>
	level === "college"
		? Math.sqrt(
				COLLEGE_GAME_LENGTH /
					(defaultGameAttributes.numPeriods *
						defaultGameAttributes.quarterLength),
			)
		: helpers.quarterLengthFactor();

// Games in a team's regular season.
export const levelNumGames = (level: AwardsLevel, season: number) =>
	level === "college" ? COLLEGE_NUM_GAMES : g.get("numGames", season);

// The conferences a conference award is given in (the college level's that
// still play).
export const levelConfs = (level: AwardsLevel, season: number) =>
	level === "college"
		? (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired)
		: g.get("confs", season);
