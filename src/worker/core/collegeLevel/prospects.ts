import { isCollegeTid } from "../../../common/college.ts";
import { COLLEGE_SAVE_REPLAYS_PROSPECTS } from "../../../common/constants.ts";
import { g } from "../../util/index.ts";
import { boardRows, boardSeason, boardValueOf } from "./declare.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";

// TOP PROSPECTS' GAMES (Save Old Box Scores' and Auto-Save Replays' college
// boxes): college players in the order of the scouts' board, as Draft
// Scouting lists them, and for each school the place of its best one.
// Worked out once a week of college days (ratings move little in between).

let cache: { key: string; ranks: Map<number, number> } | undefined;

// (For tests.)
export const clearProspectRanks = () => {
	cache = undefined;
};

// Each school's tid -> the place of its best prospect (1 = the best college
// player on the board).
export const prospectSchoolRanks = async (day: number) => {
	const key = `${g.get("lid")}:${g.get("season")}:${g.get("phase")}:${Math.floor(day / 7)}`;
	if (cache?.key === key) {
		return cache.ranks;
	}
	const valueOf = await boardValueOf("scouts");
	const rows = (await boardRows(boardSeason()))
		.filter(({ p }) => isCollegeTid(p.tid))
		.map(({ p }) => ({ p, value: valueOf(p) }))
		// (Ties by pid, as Draft Scouting lists them.)
		.sort((a, b) => b.value - a.value || a.p.pid - b.p.pid);
	const ranks = new Map<number, number>();
	for (const [i, { p }] of rows.entries()) {
		if (!ranks.has(p.tid)) {
			ranks.set(p.tid, i + 1);
		}
	}
	cache = { key, ranks };
	return ranks;
};

// Do Save Old Box Scores', Auto-Save Replays' or Stories' college boxes keep top
// prospects' games (so games need their prospectRank)?
export const prospectsKept = () =>
	!inCollegeHistory() &&
	(g.get("collegeSaveOldBoxScores")?.topProspects !== undefined ||
		(g.get("collegeSaveReplaysTids") ?? []).includes(
			COLLEGE_SAVE_REPLAYS_PROSPECTS,
		) ||
		(g.get("collegeSaveStoriesTids") ?? []).includes(
			COLLEGE_SAVE_REPLAYS_PROSPECTS,
		));

// A game's prospect rank: the better of its schools'.
export const gameProspectRank = (
	ranks: ReadonlyMap<number, number>,
	game: { homeTid: number; awayTid: number },
) => {
	const a = ranks.get(game.homeTid);
	const b = ranks.get(game.awayTid);
	if (a === undefined) {
		return b;
	}
	return b === undefined ? a : Math.min(a, b);
};
