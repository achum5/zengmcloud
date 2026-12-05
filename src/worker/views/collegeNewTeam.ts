import { PLAYER } from "../../common/constants.ts";
import { getUserSidHistory } from "../core/collegeLevel/userSidHistory.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { schoolTid } from "../../common/college.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { orderBy } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { getHistoryTeam } from "./teamHistory.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "./collegeHistory.ts";

// The college level's school picker: BBGM's Pick a New Team page with the
// schools as its teams - this season's record and tournament run, the
// program's history, its best players and the recruits it has signed (where
// a team shows its draft picks).

// Seasons each school was coached from this device (like g.get("userTid",
// season) for a team): the school it coached at the end of each season.
export const userSidOf = (season: number) => {
	const history = getUserSidHistory();
	let sid: number | undefined;
	let found = false;
	for (const row of history) {
		if (row.start <= season) {
			sid = row.sid;
			found = true;
		}
	}
	// (A league from before the history was kept: its school now.)
	return found
		? sid
		: season === g.get("season")
			? g.get("userSid")
			: undefined;
};

// Every school's seasons, read once.
const allSchoolSeasons = async () => {
	const rows = new Map<string, SchoolSeason>();
	for (const row of await idb.league.getAll("schoolSeasons")) {
		rows.set(row.rid, row);
	}
	for (const row of await idb.cache.schoolSeasons.getAll()) {
		rows.set(row.rid, row);
	}
	const bySid = new Map<number, SchoolSeason[]>();
	for (const row of rows.values()) {
		const list = bySid.get(row.sid) ?? [];
		list.push(row);
		bySid.set(row.sid, list);
	}
	for (const list of bySid.values()) {
		list.sort((a, b) => a.season - b.season);
	}
	return bySid;
};

const historyOf = (
	schoolSeasons: SchoolSeason[],
	t: { tid: number; region: string; name: string; abbrev: string },
) => {
	const h = getHistoryTeam(
		schoolSeasons.map((ss) => ({
			season: ss.season,
			won: ss.won,
			lost: ss.lost,
			tied: 0,
			otl: 0,
			playoffRoundsWon: ss.tourneyRoundsWon,
			gp: ss.gp,
			...t,
		})) as any,
		new Map(),
		{
			numPlayoffRounds: SCHOOL_TOURNEY_ROUNDS,
			roundsWonText: () => "",
		},
	);
	return {
		won: h.totalWon,
		lost: h.totalLost,
		tied: 0,
		otl: 0,
		winp: h.totalWinp,
		finalsAppearances: h.finalsAppearances,
		championships: h.championships,
		lastChampionship: h.lastChampionship,
	};
};

export const collegeNewTeam = async () => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	const coached = new Set(g.get("collegeUserSids") ?? []);
	const confs = g.get("collegeConfs") ?? [];
	const schools = await getSchools();
	const seasonsBySid = await allSchoolSeasons();

	// Prestige rank, as a team's population rank.
	const prestigeRank = new Map(
		orderBy([...schools.values()], "prestige", "desc").map((s, i) => [
			s.sid,
			i + 1,
		]),
	);

	// Each school's players this season, and the recruits it has signed for
	// the next.
	const rosters = new Map<number, any[]>();
	const signees = new Map<number, any[]>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		if (!p.school || p.school.exit !== undefined) {
			continue;
		}
		const map = p.school.year0 > season ? signees : rosters;
		const list = map.get(p.school.sid) ?? [];
		list.push(p);
		map.set(p.school.sid, list);
	}

	const teams = [];
	for (const s of orderBy([...schools.values()], ["region", "name", "sid"])) {
		// Someone in the league coaches it (yours included, as a team's page
		// leaves out your team).
		if (coached.has(s.sid) || s.sid === userSid) {
			continue;
		}
		const tid = schoolTid(s.sid);
		const t = { tid, region: s.region, name: s.name, abbrev: s.abbrev };
		const schoolSeasons = seasonsBySid.get(s.sid) ?? [];
		const ss = schoolSeasons.find((row) => row.season === season);

		const players = orderBy(
			await player.formatAll(
				orderBy(rosters.get(s.sid) ?? [], "value", "desc").slice(0, 5),
				{
					attrs: ["pid", "firstName", "lastName", "age", "watch", "value"],
					ratings: ["ovr", "pot", "pos", "skills"],
					season,
					fuzz: true,
					showNoStats: true,
					showRookies: true,
					coarsenRatings: false,
				},
			),
			"value",
			"desc",
		);

		const recruits = orderBy(
			(signees.get(s.sid) ?? []).map((p) => ({
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				pos: p.ratings.at(-1)?.pos ?? "",
				stars: p.school?.stars ?? p.collegeStars ?? 0,
				transfer: (p.school?.from?.length ?? 0) > 0,
			})),
			["stars", "name"],
			["desc", "asc"],
		);

		teams.push({
			...t,
			imgURL: schoolLogo(s),
			imgURLSmall: s.imgURLSmall,
			cid: s.cid,
			conf: confs.find((c) => c.cid === s.cid)?.name,
			prestige: Math.round(s.prestige),
			prestigeRank: prestigeRank.get(s.sid)!,
			seasonAttrs: {
				season,
				won: ss?.won ?? 0,
				lost: ss?.lost ?? 0,
				tied: 0,
				otl: 0,
			},
			roundsWonText: ss ? schoolRoundsWonText(ss) : "",
			rank: ss?.rank,
			total: historyOf(schoolSeasons, t),
			user: historyOf(
				schoolSeasons.filter((row) => userSidOf(row.season) === s.sid),
				t,
			),
			players,
			recruits,
		});
	}

	return {
		college: true as const,
		numSchools: schools.size,
		season,
		teams,
		userTid: userSid === undefined ? undefined : schoolTid(userSid),
	};
};

export type CollegeNewTeam = Awaited<ReturnType<typeof collegeNewTeam>>;
