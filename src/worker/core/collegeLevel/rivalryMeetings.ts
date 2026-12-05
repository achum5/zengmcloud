import { schoolTid, sidOfTid } from "../../../common/college.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeBracket,
	type CollegeGame,
	type SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	rebuildConf,
	rebuildNational,
	rebuildSecond,
} from "../../views/collegeTournament.ts";
import type { RivalryMeeting } from "../../views/rivalry.ts";
import {
	getSchoolGames,
	getSchoolSeasons as getSchoolSeasonsOfSeason,
	getSchoolSeasonsOf,
} from "./read.ts";

// Two schools' POSTSEASON MEETINGS for the Rivalry page, where two pro teams
// have their playoff series: each one game in a bracket (the national
// tournament, the second one, or their conference's tournament), put back
// together for past seasons as the Tournament page does, with the score
// (from the bracket, or the box score while it's kept). A season's
// postseason games in head-to-head that no bracket shows make one
// "Postseason" line.

// A round's name from the number of schools still in it.
const roundName = (bracket: CollegeBracket, round: number, games: number) => {
	const left = games * 2;
	if (bracket.kind === "ncaa") {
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

// The brackets of a season two schools could have met in.
const seasonBrackets = async (
	season: number,
	a: SchoolSeason,
	b: SchoolSeason,
) => {
	const live = g.get("collegePostseason");
	if (live?.season === season) {
		return live.brackets.filter((bracket) => bracket.kind !== "event");
	}
	const out: CollegeBracket[] = [];
	const rows = await getSchoolSeasonsOfSeason(season);
	if (a.playoffRoundsWon >= 0 && b.playoffRoundsWon >= 0) {
		const national = rebuildNational(rows);
		if (national) {
			out.push(national);
		}
	}
	if (a.secondSeed !== undefined && b.secondSeed !== undefined) {
		const second = rebuildSecond(rows);
		if (second) {
			out.push(second);
		}
	}
	if (a.cid === b.cid && a.confSeed !== undefined && b.confSeed !== undefined) {
		const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === a.cid);
		const bracket = await rebuildConf(
			rows,
			a.cid,
			`${conf?.name ?? "Conference"} Tournament`,
		);
		if (bracket) {
			out.push(bracket);
		}
	}
	return out;
};

export const collegeMeetings = async (
	tid: number,
	opp: number,
	abbrevs: Record<number, string>,
	imgURLs: Record<number, string | undefined>,
) => {
	const sid = sidOfTid(tid);
	const oppSid = sidOfTid(opp);
	const lo = Math.min(tid, opp);
	const hi = Math.max(tid, opp);
	const mySeasons = new Map(
		(await getSchoolSeasonsOf(sid)).map((ss) => [ss.season, ss]),
	);
	const oppSeasons = new Map(
		(await getSchoolSeasonsOf(oppSid)).map((ss) => [ss.season, ss]),
	);

	const meetings: (RivalryMeeting & {
		gid?: number;
		pts?: [number, number];
	})[] = [];
	for (const headToHead of await idb.merged.headToHeads.getAll()) {
		const record = headToHead.playoffs[lo]?.[hi];
		if (!record || record.won + record.lost === 0) {
			continue;
		}
		const season = headToHead.season;
		const ss = mySeasons.get(season);
		const oppSs = oppSeasons.get(season);
		// Postseason games won and lost, from the first school's side.
		const [won, lost] =
			lo === tid ? [record.won, record.lost] : [record.lost, record.won];

		const found: typeof meetings = [];
		if (ss && oppSs) {
			// Scores from the box scores still kept.
			const boxes = new Map<string, CollegeGame>();
			for (const game of await getSchoolGames(sid, season)) {
				const sids = [sidOfTid(game.won.tid), sidOfTid(game.lost.tid)];
				if (COLLEGE_POSTSEASON_KINDS.has(game.kind) && sids.includes(oppSid)) {
					boxes.set(game.kind, game);
				}
			}
			for (const bracket of await seasonBrackets(season, ss, oppSs)) {
				for (const [round, games] of bracket.rounds.entries()) {
					for (const game of games) {
						const [x, y] = game.slots;
						if (
							game.winner === undefined ||
							!(
								(x.sid === sid && y.sid === oppSid) ||
								(x.sid === oppSid && y.sid === sid)
							)
						) {
							continue;
						}
						const box = boxes.get(bracket.kind);
						let score: [number, number] | undefined;
						if (game.pts) {
							score =
								x.sid === sid
									? [game.pts[0], game.pts[1]]
									: [game.pts[1], game.pts[0]];
						} else if (box) {
							const us = box.teams.find((t) => t.tid === schoolTid(sid));
							const them = box.teams.find((t) => t.tid === schoolTid(oppSid));
							if (us && them) {
								score = [us.pts, them.pts];
							}
						}
						const roundLabel = roundName(bracket, round, games.length);
						found.push({
							season,
							round,
							finals:
								bracket.kind === "ncaa" && round === bracket.rounds.length - 1,
							label: `${bracket.name}, ${roundLabel}`,
							winnerTid: schoolTid(game.winner),
							won: game.winner === sid ? 1 : 0,
							lost: game.winner === oppSid ? 1 : 0,
							abbrevs,
							imgURLs,
							gid: game.gid ?? box?.gid,
							pts: score,
						});
					}
				}
			}
		}
		// Postseason games no bracket shows (a season whose brackets can't be
		// put back together): one line for them.
		const missingWon = won - found.filter((m) => m.won).length;
		const missingLost = lost - found.filter((m) => m.lost).length;
		if (missingWon + missingLost > 0) {
			found.push({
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
		meetings.push(...found);
	}
	// Latest first, round by round.
	meetings.sort((x, y) => y.season - x.season || y.round - x.round);
	return meetings;
};
