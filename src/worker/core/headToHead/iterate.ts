import type { HeadToHead, LiveShown } from "../../../common/types.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { COLLEGE_PLAYOFF_ROUNDS } from "../../../common/collegeHeadToHead.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";

const blankInfo = (tid: number, tid2: number, season: number) => ({
	tid,
	tid2,
	season,
	won: 0,
	lost: 0,
	tied: 0,
	otl: 0,
	pts: 0,
	oppPts: 0,
	seriesWon: 0,
	seriesLost: 0,
	finalsWon: 0,
	finalsLost: 0,
});

const iterate2 = async (
	options: {
		tid: number | "all";
		type: "regularSeason" | "playoffs" | "combined";
		season: number | "all";
		// Pages only: games still being played live left out
		// (liveGameShown.ts).
		liveShown?: LiveShown;
		// The teams looked at (and, with tid "all", gone through): the pro
		// teams if not given. Schools (the college level) by their tids.
		tids?: number[];
	},
	cb: (info: ReturnType<typeof blankInfo>) => void,
) => {
	const tids =
		options.tids ?? Array.from({ length: g.get("numTeams") }, (_, tid) => tid);

	const processHeadToHeadTeam = (headToHead: HeadToHead, tid2: number) => {
		// (A school's: the national tournament's bracket rounds.)
		const numPlayoffRounds = isSchoolTid(tid2)
			? COLLEGE_PLAYOFF_ROUNDS
			: g.get("numGamesPlayoffSeries", headToHead.season).length;

		for (const tid of tids) {
			if (tid === tid2) {
				continue;
			}

			const info = blankInfo(tid, tid2, headToHead.season);

			let found = false;
			if (options.type === "regularSeason" || options.type === "combined") {
				let record;
				let rowIsFirstTid = false;
				if (tid < tid2) {
					rowIsFirstTid = true;
					record = headToHead.regularSeason[tid]?.[tid2];
				} else {
					record = headToHead.regularSeason[tid2]?.[tid];
				}

				if (record) {
					found = true;
					info.tied += record.tied;
					if (rowIsFirstTid) {
						info.won += record.lost + record.otl;
						info.lost += record.won;
						info.otl += record.otw;
						info.pts += record.oppPts;
						info.oppPts += record.pts;
					} else {
						info.won += record.won + record.otw;
						info.lost += record.lost;
						info.otl += record.otl;
						info.pts += record.pts;
						info.oppPts += record.oppPts;
					}
				}
			}

			if (options.type === "playoffs" || options.type === "combined") {
				let record;
				let rowIsFirstTid = false;
				if (tid < tid2) {
					rowIsFirstTid = true;
					record = headToHead.playoffs[tid]?.[tid2];
				} else {
					record = headToHead.playoffs[tid2]?.[tid];
				}

				if (record) {
					found = true;

					let outcome: (typeof record)["result"];
					if (rowIsFirstTid) {
						info.won += record.lost;
						info.lost += record.won;
						info.pts += record.oppPts;
						info.oppPts += record.pts;
						if (record.result === "lost") {
							outcome = "won";
						} else if (record.result === "won") {
							outcome = "lost";
						}
					} else {
						info.won += record.won;
						info.lost += record.lost;
						info.pts += record.pts;
						info.oppPts += record.oppPts;
						outcome = record.result;
					}

					if (outcome === "won") {
						info.seriesWon += 1;
						if (numPlayoffRounds - 1 === record.round) {
							info.finalsWon += 1;
						}
					} else if (outcome === "lost") {
						info.seriesLost += 1;
						if (numPlayoffRounds - 1 === record.round) {
							info.finalsLost += 1;
						}
					}
				}
			}

			if (found) {
				cb(info);
			}
		}
	};

	const processHeadToHead = (headToHead: HeadToHead) => {
		if (options.tid === "all") {
			for (const tid2 of tids) {
				processHeadToHeadTeam(headToHead, tid2);
			}
		} else {
			processHeadToHeadTeam(headToHead, options.tid);
		}
	};

	let key;
	if (options.season !== "all") {
		key = IDBKeyRange.only(options.season);
	}

	const currentSeason = g.get("season");

	for await (const { value: headToHead } of idb.league
		.transaction("headToHeads")
		.store.iterate(key)) {
		if (headToHead.season === currentSeason) {
			// We'll do this later, from cache
			continue;
		}

		processHeadToHead(headToHead);
	}

	if (options.season === "all" || options.season === currentSeason) {
		const headToHead = await idb.cache.headToHeads.get(currentSeason);
		if (headToHead) {
			processHeadToHead(
				options.liveShown
					? options.liveShown.headToHead(headToHead)
					: headToHead,
			);
		}
	}
};

export default iterate2;
