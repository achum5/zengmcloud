import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeBracket,
	type CollegeGame,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { g } from "../util/index.ts";
import {
	getSchoolGames,
	getSchools,
	getSchoolSeasons,
	getSchoolSeasonsOf,
} from "../core/collegeLevel/read.ts";
import { seasonRecords } from "./collegeHeadToHead.ts";
import {
	rebuildConf,
	rebuildNational,
	rebuildSecond,
} from "./collegeTournament.ts";
import type { RivalryMeeting, RivalrySeason } from "./rivalry.ts";

// TWO SCHOOLS, ALL TIME (#/rivalry/<school>/<school>): the pro page's shape.
// The regular season record season by season comes from the schools' season
// rows (SchoolSeason h2h), or the box scores still kept for seasons from
// before those were kept. A postseason meeting is one game in a bracket: the
// national tournament, the second one, or their conference's tournament,
// put back together for past seasons as the Tournament page does, with the
// score when its box score is still kept.

const RECENT_SEASONS = 4;
const RECENT_GAMES = 10;
// College games are two halves.
const NUM_PERIODS = 2;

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
	const rows = await getSchoolSeasons(season);
	if (a.tourneyRoundsWon >= 0 && b.tourneyRoundsWon >= 0) {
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

export const collegeRivalry = async (tid: number, opp: number) => {
	const sid = sidOfTid(tid);
	const oppSid = sidOfTid(opp);
	const schools = await getSchools();
	const teamInfo = (t: number) => {
		const s = schools.get(sidOfTid(t));
		return {
			tid: t,
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			name: s?.name ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
			imgURLSmall: undefined as string | undefined,
			colors: s?.colors ?? [],
		};
	};
	const teams = [teamInfo(tid), teamInfo(opp)] as const;
	const abbrevs = { [tid]: teams[0].abbrev, [opp]: teams[1].abbrev };
	const imgURLs = { [tid]: teams[0].imgURL, [opp]: teams[1].imgURL };

	const oppSeasons = new Map(
		(await getSchoolSeasonsOf(oppSid)).map((ss) => [ss.season, ss]),
	);

	const seasons: RivalrySeason[] = [];
	const meetings: (RivalryMeeting & {
		gid?: number;
		pts?: [number, number];
	})[] = [];
	for (const ss of await getSchoolSeasonsOf(sid)) {
		const oppSs = oppSeasons.get(ss.season);
		if (!oppSs) {
			continue;
		}
		const { regular, post } = await seasonRecords(ss);
		const [won = 0, lost = 0, pts = 0, oppPts = 0] = regular.get(oppSid) ?? [];
		const postRow = post.get(oppSid);
		const postGames = (postRow?.[0] ?? 0) + (postRow?.[1] ?? 0);

		// Their postseason games this season, round by round.
		const found: typeof meetings = [];
		if (
			postGames > 0 ||
			// (Seasons from before h2h was kept, past the box scores.)
			(!ss.h2hPost &&
				(ss.tourneyRoundsWon >= 0 ||
					ss.secondSeed !== undefined ||
					ss.confSeed !== undefined))
		) {
			// Scores from the box scores still kept.
			const boxes = new Map<string, CollegeGame>();
			for (const game of await getSchoolGames(sid, ss.season)) {
				const sids = [sidOfTid(game.won.tid), sidOfTid(game.lost.tid)];
				if (COLLEGE_POSTSEASON_KINDS.has(game.kind) && sids.includes(oppSid)) {
					boxes.set(game.kind, game);
				}
			}
			for (const bracket of await seasonBrackets(ss.season, ss, oppSs)) {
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
							season: ss.season,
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
			// Postseason games no bracket shows (a season whose brackets
			// can't be put back together): one line for them.
			const missingWon =
				(postRow?.[0] ?? 0) - found.filter((m) => m.won).length;
			const missingLost =
				(postRow?.[1] ?? 0) - found.filter((m) => m.lost).length;
			if (missingWon + missingLost > 0) {
				found.push({
					season: ss.season,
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
		// Latest round first.
		found.sort((x, y) => y.round - x.round);
		meetings.push(...found);

		if (won + lost > 0 || found.length > 0) {
			const latest = found[0];
			seasons.push({
				season: ss.season,
				won,
				lost,
				tied: 0,
				pts,
				oppPts,
				playoffs: latest
					? { label: latest.label, winnerTid: latest.winnerTid }
					: undefined,
			});
		}
	}
	seasons.sort((x, y) => y.season - x.season);
	meetings.sort((x, y) => y.season - x.season || y.round - x.round);

	// Their latest games, as far back as box scores go.
	const currentSeason = g.get("season");
	const recent: CollegeGame[] = [];
	for (
		let season = currentSeason;
		season > currentSeason - RECENT_SEASONS && recent.length < RECENT_GAMES;
		season--
	) {
		const games = (await getSchoolGames(sid, season)).filter(
			(game) =>
				game.won.tid === schoolTid(oppSid) ||
				game.lost.tid === schoolTid(oppSid),
		);
		games.sort((x, y) => y.day - x.day || y.gid - x.gid);
		recent.push(...games);
	}

	return {
		college: true as const,
		teams,
		seasons,
		meetings,
		recent: recent.slice(0, RECENT_GAMES).map((game) => ({
			gid: game.gid,
			season: game.season,
			day: game.day,
			date: collegeDayDate(game.season, game.day),
			playoffs: COLLEGE_POSTSEASON_KINDS.has(game.kind),
			overtimes: game.overtimes,
			numPeriods: NUM_PERIODS,
			teams: [
				{ tid: game.teams[0].tid, pts: game.teams[0].pts },
				{ tid: game.teams[1].tid, pts: game.teams[1].pts },
			] as [{ tid: number; pts: number }, { tid: number; pts: number }],
		})),
		userTids: g.get("userTids"),
	};
};
