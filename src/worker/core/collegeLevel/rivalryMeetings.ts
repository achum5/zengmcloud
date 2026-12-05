import { sidOfTid } from "../../../common/college.ts";
import type { CollegePlayoffSeries } from "../../../common/collegePlayoffSeries.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
} from "../../../common/collegeTypes.ts";
import type { CollegePlayoffInfo } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import type { RivalryMeeting } from "../../views/rivalry.ts";
import { findSeries } from "../../views/playoffSeries.ts";
import { getSchoolGames } from "./read.ts";

// Two schools' POSTSEASON MEETINGS for the Rivalry page, where two pro teams
// have their playoff series: each one game in a tournament's playoffSeries
// row (common/collegePlayoffSeries.ts), with the score (from the row, or the
// box score while it's kept). A season's postseason games in head-to-head
// that no row shows make one "Postseason" line.

export type CollegeMeeting = RivalryMeeting & {
	gid?: number;
	pts?: [number, number];
};

// A round's name from the number of schools still in it.
const roundName = (
	kind: CollegePlayoffInfo["kind"],
	round: number,
	games: number,
) => {
	const left = games * 2;
	if (kind === "ncaa") {
		if (round === 0) {
			return "Opening Round";
		}
		if (left === 8) {
			return "Regional Final";
		}
		if (left === 4) {
			return "National Semifinal";
		}
		if (left === 2) {
			return "Championship";
		}
		return `Round of ${left}`;
	}
	return left === 2
		? "Final"
		: left === 4
			? "Semifinal"
			: left === 8
				? "Quarterfinal"
				: `Round of ${left}`;
};

// The schools' game in one tournament's row, if they met in it.
export const collegeMeeting = async (
	row: CollegePlayoffSeries,
	tid: number,
	opp: number,
	abbrevs: Record<number, string>,
	imgURLs: Record<number, string | undefined>,
): Promise<CollegeMeeting | undefined> => {
	const hit = findSeries(row.series, tid, opp);
	if (!hit) {
		return;
	}
	const { home, away } = hit.matchup;
	const mine = home.tid === tid ? home : away!;
	const theirs = mine === home ? away! : home;
	if (mine.won + theirs.won === 0) {
		// (Not played yet.)
		return;
	}
	const { season, kind, name } = row.college;
	let pts: [number, number] | undefined =
		mine.pts !== undefined && theirs.pts !== undefined
			? [mine.pts, theirs.pts]
			: undefined;
	let gid = hit.matchup.gids?.[0];
	if (!pts || gid === undefined) {
		// From the box score, while it's kept.
		const box = (await getSchoolGames(sidOfTid(tid), season)).find(
			(game: CollegeGame) =>
				game.kind === kind &&
				COLLEGE_POSTSEASON_KINDS.has(game.kind) &&
				[game.won.tid, game.lost.tid].includes(opp),
		);
		if (box) {
			gid ??= box.gid;
			const us = box.teams.find((t) => t.tid === tid);
			const them = box.teams.find((t) => t.tid === opp);
			if (!pts && us && them) {
				pts = [us.pts, them.pts];
			}
		}
	}
	return {
		season,
		round: hit.round,
		finals: kind === "ncaa" && hit.round === row.series.length - 1,
		label: `${name}, ${roundName(kind, hit.round, row.series[hit.round]!.length)}`,
		winnerTid: mine.won ? tid : theirs.won ? opp : undefined,
		won: mine.won,
		lost: theirs.won,
		abbrevs,
		imgURLs,
		gid,
		pts,
	};
};

// Postseason games in head-to-head that no tournament row shows (a season
// whose brackets couldn't be put back together): one line a season.
export const missingCollegeMeetings = async (
	tid: number,
	opp: number,
	found: CollegeMeeting[],
	abbrevs: Record<number, string>,
	imgURLs: Record<number, string | undefined>,
) => {
	const lo = Math.min(tid, opp);
	const hi = Math.max(tid, opp);
	const out: CollegeMeeting[] = [];
	for (const headToHead of await idb.merged.headToHeads.getAll()) {
		const record = headToHead.playoffs[lo]?.[hi];
		if (!record || record.won + record.lost === 0) {
			continue;
		}
		const season = headToHead.season;
		const [won, lost] =
			lo === tid ? [record.won, record.lost] : [record.lost, record.won];
		const seasonFound = found.filter((m) => m.season === season);
		const missingWon = won - seasonFound.filter((m) => m.won).length;
		const missingLost = lost - seasonFound.filter((m) => m.lost).length;
		if (missingWon + missingLost > 0) {
			out.push({
				season,
				round: -1,
				finals: false,
				label: "Postseason",
				winnerTid:
					missingWon > missingLost
						? tid
						: missingLost > missingWon
							? opp
							: undefined,
				won: Math.max(0, missingWon),
				lost: Math.max(0, missingLost),
				abbrevs,
				imgURLs,
			});
		}
	}
	return out;
};
