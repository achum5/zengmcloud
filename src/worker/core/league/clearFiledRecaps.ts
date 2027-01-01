// Remove every FILED game and day recap in the league, so the automatic ones
// show everywhere again.
//
// Auto recaps are generated fresh on each view and never stored (see
// getDayGamesForRecap), so they always reflect the current generator - there is
// nothing to "regenerate". What can be stale is a recap somebody FILED: the AI
// and manual recap flows write Game.note (a box score's recap) and
// Game.dayNote (a whole day's), and a filed recap always wins over the
// automatic one. Clearing them is what actually puts every box score back on
// the current system.
//
// Irreversible: filed recaps are the user's own text and are not backed up
// anywhere, which is why this lives in the Danger Zone behind a confirmation.

import { changeRows } from "../../db/changeRows.ts";
import { COLLEGE_GID_MIN } from "../../../common/college.ts";

export type ClearedRecapCounts = {
	games: number;
	days: number;
};

export const clearFiledRecaps = async (): Promise<ClearedRecapCounts> => {
	const counts: ClearedRecapCounts = { games: 0, days: 0 };

	// (Pro games: college game notes are the college Notes page's.)
	await changeRows(
		"games",
		(game) => {
			const { note, noteBool, dayNote, dayNoteBool, ...rest } = game;
			const filedGame = note !== undefined || noteBool !== undefined;
			const filedDay = dayNote !== undefined || dayNoteBool !== undefined;
			if (filedGame) {
				counts.games += 1;
			}
			if (filedDay) {
				counts.days += 1;
			}
			return filedGame || filedDay ? rest : undefined;
		},
		IDBKeyRange.upperBound(COLLEGE_GID_MIN, true),
	);

	return counts;
};
