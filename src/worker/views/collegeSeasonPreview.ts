import { schoolTid, sidOfTid } from "../../common/college.ts";
import { coarsenPlayerForDisplay } from "../../common/coarsenRating.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { hideTeamOvr } from "../../common/teamRatings.ts";
import { orderBy } from "../../common/utils.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { player, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { collegeStatRows } from "./collegePlayers.ts";
import { schoolPlayersByTid } from "./powerRankings.ts";
import { schoolRoundsWonText } from "../util/schoolRoundsWon.ts";

// SEASON PREVIEW for the college level: the pro page fed the schools. Top
// players, who got better or worse over the offseason, the top freshmen
// (with their recruiting stars), the best schools and who rose or fell
// (school ratings on their own scale, as on Power Rankings: the middle
// school 50), and the best transfers.

const NUM_PLAYERS_TO_SHOW = 10;
const NUM_TEAMS_TO_SHOW = 5;

const RATINGS = [
	"ovr",
	"pot",
	"dovr",
	"dpot",
	"pos",
	"skills",
	"ovrs",
] as const;

// School ratings on the college scale: the middle school 50, a standard
// deviation 10 (as on Power Rankings).
const centered = (raw: Map<number, number>) => {
	const ovrs = [...raw.values()].sort((a, b) => a - b);
	if (ovrs.length < 2) {
		return new Map<number, number>();
	}
	const median = ovrs[Math.floor(ovrs.length / 2)]!;
	const mean = ovrs.reduce((a, b) => a + b, 0) / ovrs.length;
	const sd =
		Math.sqrt(ovrs.reduce((a, b) => a + (b - mean) ** 2, 0) / ovrs.length) || 1;
	return new Map(
		[...raw].map(([tid, ovr]) => [
			tid,
			Math.round(50 + (10 * (ovr - median)) / sd),
		]),
	);
};

// Each school's rating that season.
const schoolOvrs = async (season: number) => {
	const raw = new Map<number, number>();
	for (const [tid, players] of await schoolPlayersByTid(season)) {
		raw.set(tid, team.ovr(players));
	}
	return centered(raw);
};

export const collegeSeasonPreview = async (season: number) => {
	const current = season === g.get("season");
	const schools = await getSchools();

	// Who was at which school that season.
	const sidOfPid = new Map<number, number>();
	let playersRaw: Player[];
	if (current) {
		// The rosters, and anyone who played this season and has since left
		// (declared for the draft, graduated).
		playersRaw = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter((p) => p.school !== undefined && p.school.year0 <= season);
		for (const p of playersRaw) {
			sidOfPid.set(p.pid, p.school!.sid);
		}
		const left = new Map<number, number>();
		for (const row of await collegeStatRows(season)) {
			if (!sidOfPid.has(row.pid)) {
				left.set(row.pid, row.sid);
			}
		}
		for (const p of await idb.merged.players.getAll({
			pids: [...left.keys()],
		})) {
			sidOfPid.set(p.pid, left.get(p.pid)!);
			playersRaw.push(p);
		}
	} else {
		for (const row of await collegeStatRows(season)) {
			sidOfPid.set(row.pid, row.sid);
		}
		playersRaw = await idb.merged.players.getAll({
			pids: [...sidOfPid.keys()],
		});
	}
	const prevSidOfPid = new Map(
		(await collegeStatRows(season - 1)).map((row) => [row.pid, row.sid]),
	);

	const formatted = await player.formatAll(playersRaw, {
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"age",
			"watch",
			"value",
			"draft",
			"injury",
		],
		ratings: RATINGS,
		season,
		fuzz: true,
		showNoStats: true,
		showRookies: true,
		coarsenRatings: false,
	});
	const rawByPid = new Map(playersRaw.map((p) => [p.pid, p]));

	const players = formatted.flatMap((p) => {
		const pid = p.pid as number;
		const sid = sidOfPid.get(pid);
		const school = rawByPid.get(pid)?.school;
		if (sid === undefined) {
			return [];
		}
		const freshman = school?.year0 === season;
		return [
			{
				...p,
				pid,
				tid: schoolTid(sid),
				abbrev: schools.get(sid)?.abbrev ?? "???",
				collegeYear0: school?.year0,
				// A freshman's recruiting stars, where a pro rookie shows his
				// draft pick.
				collegeStars: freshman ? (school?.stars ?? 0) : undefined,
			},
		];
	});

	const playersTopAll = orderBy(players, (p) => p.ratings.ovr, "desc");
	const playersTop = playersTopAll.slice(0, NUM_PLAYERS_TO_SHOW);
	const playersImproving = orderBy(
		playersTopAll.filter((p) => p.ratings.dovr > 0),
		(p) => p.ratings.ovr + 2 * p.ratings.dovr,
		"desc",
	).slice(0, NUM_PLAYERS_TO_SHOW);
	const playersDeclining = orderBy(
		playersTopAll.filter((p) => p.ratings.dovr < 0),
		(p) => p.ratings.ovr - 3 * p.ratings.dovr,
		"desc",
	).slice(0, NUM_PLAYERS_TO_SHOW);
	const playersTopRookies = orderBy(
		playersTopAll.filter((p) => p.collegeYear0 === season),
		(p) => p.ratings.ovr,
		"desc",
	).slice(0, NUM_PLAYERS_TO_SHOW);

	// Transfers: at another school last season.
	const playersNewTeam = [];
	for (const p of playersTopAll) {
		const prevSid = prevSidOfPid.get(p.pid);
		if (prevSid !== undefined && schoolTid(prevSid) !== p.tid) {
			playersNewTeam.push({
				...p,
				prevTid: schoolTid(prevSid),
				prevAbbrev: schools.get(prevSid)?.abbrev ?? "???",
			});
			if (playersNewTeam.length === NUM_PLAYERS_TO_SHOW) {
				break;
			}
		}
	}

	// (This season's from the players above, the ones who've left too.)
	const ovrs = centered(
		new Map(
			[...Map.groupBy(players, (p) => p.tid)].map(([tid, list]) => [
				tid,
				team.ovr(list),
			]),
		),
	);
	const ovrsPrev = await schoolOvrs(season - 1);
	const prevSeasons = new Map(
		(await getSchoolSeasons(season - 1)).map((ss) => [
			schoolTid(sidOfTid(ss.tid)),
			ss,
		]),
	);
	const playersByTid = Map.groupBy(players, (p) => p.tid);
	const teamSeasons = (await getSchoolSeasons(season)).map((ss) => {
		const tid = schoolTid(sidOfTid(ss.tid));
		const s = schools.get(sidOfTid(ss.tid));
		const ovr = ovrs.get(tid) ?? 50;
		const prev = prevSeasons.get(tid);
		return {
			tid,
			abbrev: s?.abbrev ?? "???",
			region: s?.region ?? "",
			name: s?.name ?? "",
			ovr,
			dovr: ovr - (ovrsPrev.get(tid) ?? ovr),
			players: orderBy(
				playersByTid.get(tid) ?? [],
				(p) => p.ratings.ovr,
				"desc",
			).slice(0, 2),
			lastSeason: prev
				? {
						won: prev.won,
						lost: prev.lost,
						tied: 0,
						otl: 0,
						roundsWonText:
							prev.playoffRoundsWon >= 0 ? schoolRoundsWonText(prev) : "",
					}
				: undefined,
		};
	});

	const hideTeamStrength = hideTeamOvr({
		challengeNoRatings: g.get("challengeNoRatings"),
		hideTeamRatings: g.get("hideTeamRatings"),
	});
	const teamsTop = hideTeamStrength
		? []
		: orderBy(teamSeasons, "ovr", "desc").slice(0, NUM_TEAMS_TO_SHOW);
	const teamsImproving = hideTeamStrength
		? []
		: orderBy(
				teamSeasons.filter((t) => t.dovr > 0),
				"dovr",
				"desc",
			).slice(0, NUM_TEAMS_TO_SHOW);
	const teamsDeclining = hideTeamStrength
		? []
		: orderBy(
				teamSeasons.filter((t) => t.dovr < 0),
				"dovr",
				"asc",
			).slice(0, NUM_TEAMS_TO_SHOW);

	const coarse = g.get("hideRatingsOnesDigit");
	const forDisplay = <T extends { ratings: any }>(list: T[]): T[] =>
		coarse
			? list.map((p) =>
					coarsenPlayerForDisplay(
						p,
						RATINGS,
						g.get("hideRatingsOnesDigitExceptProspects"),
					),
				)
			: list;
	const teamsForDisplay = <T extends { players: any[] }>(list: T[]): T[] =>
		coarse ? list.map((t) => ({ ...t, players: forDisplay(t.players) })) : list;

	return {
		college: true,
		playersDeclining: forDisplay(playersDeclining),
		playersImproving: forDisplay(playersImproving),
		playersNewTeam: forDisplay(playersNewTeam),
		playersTop: forDisplay(playersTop),
		playersTopRookies: forDisplay(playersTopRookies),
		season,
		teamsDeclining: teamsForDisplay(teamsDeclining),
		teamsImproving: teamsForDisplay(teamsImproving),
		teamsTop: teamsForDisplay(teamsTop),
	};
};
