import { PHASE } from "../../../common/constants.ts";
import getWinner from "../../../common/getWinner.ts";
import type { HeadToHead } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";

type PlayedGame = {
	tids: [number, number];
	pts: [number, number];
	sPts: [number, number] | undefined;
	overtime: boolean;
};

// The pair with the lowest tid first, as the rows are kept, and who won
// (0: the lowest tid).
const matchupOf = ({ tids, pts, sPts }: PlayedGame) => {
	const i = tids[0] <= tids[1] ? 0 : 1;
	const j = i === 0 ? 1 : 0;
	return {
		i,
		j,
		t0: tids[i],
		t1: tids[j],
		winner: getWinner([
			{ pts: pts[i], sPts: sPts?.[i] },
			{ pts: pts[j], sPts: sPts?.[j] },
		]),
	} as const;
};

// One regular season game into a season's row.
export const addRegularSeasonGame = (
	headToHead: HeadToHead,
	game: PlayedGame,
	otl: boolean,
) => {
	const { i, j, t0, t1, winner } = matchupOf(game);
	headToHead.regularSeason[t0] ??= {};
	const row = (headToHead.regularSeason[t0][t1] ??= {
		won: 0,
		lost: 0,
		tied: 0,
		otl: 0,
		otw: 0,
		pts: 0,
		oppPts: 0,
	});
	const extra = game.overtime && otl;
	if (winner === 0) {
		row[extra ? "otw" : "won"] += 1;
	} else if (winner === -1) {
		row.tied += 1;
	} else {
		row[extra ? "otl" : "lost"] += 1;
	}
	row.pts += game.pts[i];
	row.oppPts += game.pts[j];
};

const addGame = async ({
	tids,
	pts,
	sPts,
	overtime,
	playoffRound,
	seriesWinner,
	season = g.get("season"),
	playoffs = g.get("phase") === PHASE.PLAYOFFS,
}: {
	tids: [number, number];
	pts: [number, number];
	sPts: [number, number] | undefined;
	overtime: boolean;
	playoffRound?: number;
	seriesWinner?: number;
	season?: number;
	playoffs?: boolean;
}) => {
	const otl = g.get("otl", season);

	const headToHead: HeadToHead = (await idb.cache.headToHeads.get(season)) ?? {
		season,
		regularSeason: {},
		playoffs: {},
	};

	const { i, j, t0, t1, winner } = matchupOf({ tids, pts, sPts, overtime });

	// All-Star Game
	if (t0 < 0 || t1 < 0) {
		return;
	}

	if (!playoffs) {
		addRegularSeasonGame(headToHead, { tids, pts, sPts, overtime }, !!otl);
	} else {
		if (!headToHead.playoffs[t0]) {
			headToHead.playoffs[t0] = {};
		}

		if (!headToHead.playoffs[t0][t1]) {
			if (playoffRound === undefined) {
				// In some weird cases (like game in schedule still after playoffs end) this can happen. Maybe would be better to make this a hard error and prevent this from ever happening, but headToHead is just not that important of a feature.
				return;
			}

			headToHead.playoffs[t0][t1] = {
				round: playoffRound,
				result: undefined,
				won: 0,
				lost: 0,
				pts: 0,
				oppPts: 0,
			};
		}

		if (winner === 0) {
			headToHead.playoffs[t0][t1].won += 1;
		} else {
			headToHead.playoffs[t0][t1].lost += 1;
		}

		headToHead.playoffs[t0][t1].pts += pts[i];
		headToHead.playoffs[t0][t1].oppPts += pts[j];

		if (seriesWinner === tids[i]) {
			headToHead.playoffs[t0][t1].result = "won";
		} else if (seriesWinner === tids[j]) {
			headToHead.playoffs[t0][t1].result = "lost";
		}
	}

	await idb.cache.headToHeads.put(headToHead);
};

export default addGame;
