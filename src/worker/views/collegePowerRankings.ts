import { collegeGidRange, schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	PLAYER,
	RATINGS,
} from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { player } from "../core/index.ts";
import {
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { collegeStatRows } from "./collegePlayers.ts";
import { addPowerRankingsStuffToTeams } from "./powerRankings.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import type { TeamOvrDisplay } from "../../common/teamRatings.ts";

// The college level on the pro Power Rankings page (its season type
// "college"): every school ranked the same way the pro teams are, from its
// results and its roster, with its conference where a team has its
// conference and division.

// Each school's last ten games this season ("7-3"): read by key from the
// box scores' indexes (no box scores read), in the order they were played.
export const schoolLastTens = async (season: number) => {
	const dayOfGid = new Map<number, number>();
	const [minGid, maxGid] = collegeGidRange(season);
	const index = idb.league.transaction("games").store.index("season, day");
	let cursor = await index.openKeyCursor(
		IDBKeyRange.bound([season], [season, Infinity]),
	);
	while (cursor) {
		// (Pro games share the index.)
		const gid = cursor.primaryKey;
		if (gid >= minGid && gid < maxGid) {
			dayOfGid.set(gid, (cursor.key as [number, number])[1]);
		}
		cursor = await cursor.continue();
	}

	const results = new Map<number, { gid: number; won: boolean }[]>();
	const add = (sid: number, gid: number, won: boolean) => {
		let list = results.get(sid);
		if (!list) {
			list = [];
			results.set(sid, list);
		}
		if (!list.some((game) => game.gid === gid)) {
			list.push({ gid, won });
		}
	};

	const schools = await idb.cache.schools.getAll();
	const tx = idb.league.transaction("games");
	await Promise.all(
		schools.flatMap((s) =>
			(["won.tid, season", "lost.tid, season"] as const).map(async (name) => {
				const gids = await tx.store
					.index(name)
					.getAllKeys(IDBKeyRange.only([schoolTid(s.sid), season]));
				for (const gid of gids) {
					add(s.sid, gid, name === "won.tid, season");
				}
			}),
		),
	);
	for (const game of Object.values(await idb.cache.collegeGamesByKey())) {
		if (game.season === season) {
			dayOfGid.set(game.gid, game.day);
			add(sidOfTid(game.won.tid), game.gid, true);
			add(sidOfTid(game.lost.tid), game.gid, false);
		}
	}

	const lastTens = new Map<number, string>();
	for (const [sid, games] of results) {
		games.sort(
			(a, b) =>
				(dayOfGid.get(a.gid) ?? 0) - (dayOfGid.get(b.gid) ?? 0) ||
				a.gid - b.gid,
		);
		const last = games.slice(-10);
		const won = last.filter((game) => game.won).length;
		lastTens.set(sid, `${won}-${last.length - won}`);
	}
	return lastTens;
};

// Each school's players that season, formatted for the team ratings.
export const schoolPlayers = async (season: number) => {
	const current = season === g.get("season");
	let playersRaw: Player[];
	const sidOfPid = new Map<number, number>();
	// Games and minutes a game, for the average age weighted by playing time
	// (team.avgAge), as a pro team's.
	const playingTime = new Map<number, { gp: number; min: number }>();
	const statRows = await collegeStatRows(season);
	for (const row of statRows) {
		const line = row;
		playingTime.set(row.pid, {
			gp: line.gp,
			min: line.gp > 0 ? line.min / line.gp : 0,
		});
	}
	if (current) {
		playersRaw = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter((p) => p.school !== undefined && p.school.year0 <= season);
		for (const p of playersRaw) {
			sidOfPid.set(p.pid, p.school!.sid);
		}
	} else {
		for (const row of statRows) {
			sidOfPid.set(row.pid, row.sid);
		}
		playersRaw = await idb.merged.players.getAll({
			pids: [...sidOfPid.keys()],
		});
	}

	const formatted = await player.formatAll(playersRaw, {
		attrs: ["tid", "injury", "value", "age", "pid"],
		ratings: ["ovr", "pos", "ovrs", ...RATINGS],
		season,
		showNoStats: true,
		showRookies: true,
		fuzz: true,
		coarsenRatings: false,
	});

	const byTid = new Map<number, any[]>();
	for (const p of formatted) {
		const sid = sidOfPid.get(p.pid);
		if (sid === undefined) {
			continue;
		}
		const tid = schoolTid(sid);
		const list = byTid.get(tid) ?? [];
		list.push({
			...p,
			stats: playingTime.get(p.pid as number) ?? { gp: 0, min: 0 },
		});
		byTid.set(tid, list);
	}
	// (Sorted by pid, as the pro teams' are, so ties break the same way.)
	for (const list of byTid.values()) {
		list.sort((a, b) => a.pid - b.pid);
	}
	return byTid;
};

export const collegePowerRankings = async (season: number) => {
	const schools = await getSchools();
	const schoolSeasons = await getSchoolSeasons(season);
	const lastTens = await schoolLastTens(season);
	const teamStats = await getSchoolTeamStats(season);
	// A conference deleted since shows only in the seasons it was played.
	const confs = (g.get("collegeConfs") ?? []).filter(
		(conf) => !conf.retired || schoolSeasons.some((ss) => ss.cid === conf.cid),
	);

	const teams = schoolSeasons.map((ss) => {
		const s = schools.get(sidOfTid(ss.tid));
		const stats = sumSchoolStats(teamStats.get(sidOfTid(ss.tid)));
		const gp = stats.gp!;
		const imgURL = s ? schoolLogo(s) : undefined;
		return {
			tid: ss.tid,
			playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
			depth: undefined,
			playThroughPlan: undefined,
			seasonAttrs: {
				won: ss.won,
				lost: ss.lost,
				tied: 0,
				otl: 0,
				lastTen: lastTens.get(sidOfTid(ss.tid)) ?? "0-0",
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				name: s?.name ?? "",
				cid: ss.cid,
				did: ss.cid,
				imgURL,
				imgURLSmall: s?.imgURLSmall ?? imgURL,
			},
			stats: {
				gp,
				mov: gp > 0 ? (stats.pts! - stats.oppPts!) / gp : 0,
				pts: gp > 0 ? stats.pts! / gp : 0,
				oppPts: gp > 0 ? stats.oppPts! / gp : 0,
				playoffs: false,
			},
		};
	});

	const ranked = await addPowerRankingsStuffToTeams(
		teams,
		season,
		"regularSeason",
		undefined,
		await schoolPlayers(season),
	);

	// Hidden as the pro teams' are; there are no old school ratings to show
	// in their place.
	const { display } = await getTeamOvrOverride(season);
	const teamOvr: TeamOvrDisplay =
		display.type === "delayed" ? { type: "hidden" } : display;

	return {
		college: true,
		confs: confs.map((conf) => ({
			cid: conf.cid,
			name: conf.name,
		})),
		divs: [],
		playoffs: "college",
		season,
		teams: ranked.map((t) => ({
			...t,
			ats: "",
			powerRankings: { ...t.powerRankings, ovrDelayed: undefined },
		})),
		teamOvr,
		ties: false,
		otl: false,
	};
};
