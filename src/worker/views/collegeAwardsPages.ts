import { schoolTid, sidOfTid } from "../../common/college.ts";
import { getUserSidHistory } from "../core/collegeLevel/userSidHistory.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { School, SchoolSeason } from "../../common/collegeTypes.ts";
import type {
	Award,
	AwardInfoIndividual,
	AwardInfoTeam,
	AwardPlayer,
	Awards,
} from "../../common/types.ts";
import { range } from "../../common/utils.ts";
import { NATIONAL_AWARDS } from "../core/collegeLevel/awards.ts";
import { getSchools, getSchoolStats } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { PlayersCache } from "../db/PlayersCache.ts";
import { g, helpers } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "./collegeHistory.ts";

// The college level's history pages, each the pro page fed the schools: the
// season summary (History), League History, Awards Records and Team
// Records. Awards come from collegeAwards (collegeLevel/awards.ts), titles
// and tournament runs from the schools' season rows.

const allSchoolSeasons = async () => {
	const rows = new Map<string, SchoolSeason>();
	for (const row of await idb.league.getAll("schoolSeasons")) {
		rows.set(row.rid, row);
	}
	for (const row of await idb.cache.schoolSeasons.getAll()) {
		rows.set(row.rid, row);
	}
	return [...rows.values()].sort(
		(a, b) => a.season - b.season || a.sid - b.sid,
	);
};

const allCollegeAwards = async () =>
	(await idb.merged.collegeAwards.getAll()).sort((a, b) => a.season - b.season);

const confsList = () => g.get("collegeConfs") ?? [];

const confAbbrev = (cid: number) => {
	const conf = confsList().find((conf) => conf.cid === cid);
	return conf?.abbrev ?? conf?.name ?? "";
};

// "ACC Player of the Year", as BBGM names a conference's award.
const awardName = (award: Pick<Award, "group" | "name">) =>
	award.group?.type === "conf"
		? `${confAbbrev(award.group.cid)} ${award.name}`
		: award.name;

const isNationalChampion = (ss: SchoolSeason) =>
	ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS;

// The last college season whose national title game has been played.
export const lastCompleteCollegeSeason = async () => {
	const season = g.get("season");
	const national = g
		.get("collegePostseason")
		?.brackets.find((b) => b.kind === "ncaa");
	return g.get("collegePostseason")?.season === season &&
		national?.champion !== undefined
		? season
		: season - 1;
};

const posOf = (
	p: { ratings: { season: number; pos: string }[] },
	season: number,
) =>
	p.ratings.findLast((row) => row.season === season)?.pos ??
	p.ratings.at(-1)?.pos;

// HISTORY (the season summary).
export const collegeSeasonSummary = async (season: number) => {
	const awards = await idb.merged.collegeAwards.get(season);
	if (!awards) {
		return { invalidSeason: true as const, season, college: true };
	}
	const schools = await getSchools();
	const schoolSeasons = (await allSchoolSeasons()).filter(
		(ss) => ss.season === season,
	);
	const ssByTid = new Map(schoolSeasons.map((ss) => [schoolTid(ss.sid), ss]));
	const teamOf = (tid: number) => {
		const s = schools.get(sidOfTid(tid));
		const ss = ssByTid.get(tid);
		return {
			tid,
			seasonAttrs: {
				playoffRoundsWon: ss?.tourneyRoundsWon ?? -1,
				abbrev: s?.abbrev ?? "???",
				region: s?.region ?? "",
				name: s?.name ?? "",
				won: ss?.won ?? 0,
				lost: ss?.lost ?? 0,
				tied: 0,
				otl: 0,
			},
		};
	};

	const playersCache = new PlayersCache();
	const augmentPlayer = async ({
		pid,
		tid,
		statOverrides,
	}: AwardPlayer & { pos?: string }) => {
		const p = await playersCache.get(pid);
		if (!p) {
			return;
		}
		return {
			pid,
			name: `${p.firstName} ${p.lastName}`,
			pos: posOf(p, season) ?? "",
			statOverrides,
			stats: {
				...statOverrides,
				tid,
				abbrev: schools.get(sidOfTid(tid))?.abbrev ?? "???",
			} as Record<string, any> & { tid: number; abbrev: string },
		};
	};

	type Augmented = Awaited<ReturnType<typeof augmentPlayer>>;
	const individualAwards: (Omit<AwardInfoIndividual, "winner"> & {
		winner: Augmented;
	})[] = [];
	const individualAwardsPlayoffs: typeof individualAwards = [];
	const teamAwards: (Omit<AwardInfoTeam, "winner"> & {
		winner: (Augmented | { pos?: string })[][];
	})[] = [];
	for (const award of awards.awards) {
		if (award.numTeams === undefined) {
			const first = award.winner[0];
			const augmented = {
				...award,
				numTeams: undefined,
				// (The conference tournament MVPs are listed together, as the
				// pros' conference finals MVPs.)
				name:
					typeof award.statRange === "number" ? award.name : awardName(award),
				winner:
					first?.pid === undefined ? undefined : await augmentPlayer(first),
			};
			if (typeof award.statRange === "number") {
				individualAwardsPlayoffs.push(augmented);
			} else {
				individualAwards.push(augmented);
			}
		} else {
			const winner: (Augmented | { pos?: string })[][] = [];
			for (const team of award.winner) {
				const out = [];
				for (const p of team) {
					out.push(p.pid === undefined ? p : await augmentPlayer(p));
				}
				winner.push(out);
			}
			teamAwards.push({
				...award,
				name: awardName(award),
				winner,
			});
		}
	}

	const bestRecordConfs = new Map<number, ReturnType<typeof teamOf>>();
	for (const [cid, tid] of Object.entries(awards.bestRecordConfs)) {
		bestRecordConfs.set(Number(cid), teamOf(tid));
	}
	// Indexed by cid, as the page reads them.
	const confs: { cid: number; name: string }[] = [];
	for (const conf of confsList()) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}

	// The national tournament's MOP ahead of the conference tournaments'.
	const confOrder = (award: { group?: Award["group"] }) =>
		award.group?.type === "conf" ? award.group.cid + 1 : 0;
	individualAwardsPlayoffs.sort((a, b) => confOrder(a) - confOrder(b));

	const champSs = schoolSeasons.find(isNationalChampion);
	return {
		awards: {
			season,
			bestRecordConfs,
			individualAwards,
			individualAwardsPlayoffs,
			teamAwards,
		},
		champ: champSs ? teamOf(schoolTid(champSs.sid)) : undefined,
		college: true,
		confs,
		invalidSeason: false as const,
		retiredPlayers: [],
		retiredStat: "ws" as const,
		season,
	};
};

// LEAGUE HISTORY.
export const collegeHistoryAll = async () => {
	const schools = await getSchools();
	const schoolSeasons = await allSchoolSeasons();
	const awardsRows = await allCollegeAwards();
	const awardsBySeason = new Map(awardsRows.map((row) => [row.season, row]));
	const maxSeason = await lastCompleteCollegeSeason();
	const minSeason = Math.min(
		schoolSeasons[0]?.season ?? Infinity,
		awardsRows[0]?.season ?? Infinity,
	);

	const formatTeam = (ss: SchoolSeason) => {
		const s = schools.get(ss.sid);
		const logo = s ? schoolLogo(s) : undefined;
		return {
			missing: false as const,
			tid: schoolTid(ss.sid),
			seed: ss.seed,
			abbrev: s?.abbrev ?? "???",
			region: s?.region ?? "???",
			name: s?.name ?? "",
			won: ss.won,
			lost: ss.lost,
			tied: 0,
			otl: 0,
			imgURL: logo,
			imgURLSmall: s?.imgURLSmall ?? logo,
			count: 0,
		};
	};
	type FormattedTeam = ReturnType<typeof formatTeam>;

	const champs = new Map<number, SchoolSeason>();
	const runnersUp = new Map<number, SchoolSeason>();
	for (const ss of schoolSeasons) {
		if (ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS) {
			champs.set(ss.season, ss);
		} else if (ss.tourneyRoundsWon === SCHOOL_TOURNEY_ROUNDS - 1) {
			runnersUp.set(ss.season, ss);
		}
	}

	const awardTypes: { name: string; shortName: string }[] = [];
	const seenAwardTypes = new Set<string>();
	const playersCache = new PlayersCache();
	const seasons = [];
	for (const season of Number.isFinite(minSeason)
		? range(maxSeason, minSeason - 1)
		: []) {
		const a = awardsBySeason.get(season);
		const awards = [];
		// The tournament's MOP first, next to the champion; national
		// awards only (each conference's would be a column of its own).
		const sorted = (a?.awards ?? [])
			.filter(
				(award): award is AwardInfoIndividual =>
					award.numTeams === undefined && !award.group,
			)
			.sort(
				(x, y) => (x.statRange === -1 ? 0 : 1) - (y.statRange === -1 ? 0 : 1),
			);
		for (const award of sorted) {
			const winner = award.winner[0];
			if (winner?.pid === undefined) {
				continue;
			}
			const p = await playersCache.get(winner.pid);
			if (!p) {
				continue;
			}
			if (!seenAwardTypes.has(award.shortName)) {
				seenAwardTypes.add(award.shortName);
				awardTypes.push({ name: award.name, shortName: award.shortName });
			}
			awards.push({
				abbrev: schools.get(sidOfTid(winner.tid))?.abbrev ?? "???",
				awardName: award.name,
				awardShortName: award.shortName,
				count: 0,
				name: `${p.firstName} ${p.lastName}`,
				pid: winner.pid,
				pos: undefined,
				tid: winner.tid,
			});
		}
		const champ = champs.get(season);
		const runnerUp = runnersUp.get(season);
		seasons.push({
			season,
			champ: champ ? (formatTeam(champ) as FormattedTeam) : undefined,
			runnerUp: runnerUp ? (formatTeam(runnerUp) as FormattedTeam) : undefined,
			awards,
		});
	}

	// Count up titles/awards per school/player, oldest first.
	const counts = {
		awards: {} as Record<string, Record<number, number>>,
		champ: {} as Record<number, number>,
		runnerUp: {} as Record<number, number>,
	};
	for (const row of seasons.toReversed()) {
		for (const category of ["champ", "runnerUp"] as const) {
			const t = row[category];
			if (t) {
				counts[category][t.tid] = (counts[category][t.tid] ?? 0) + 1;
				t.count = counts[category][t.tid]!;
			}
		}
		for (const award of row.awards) {
			const byPid = (counts.awards[award.awardShortName] ??= {});
			byPid[award.pid] = (byPid[award.pid] ?? 0) + 1;
			award.count = byPid[award.pid]!;
		}
	}

	return {
		awards: awardTypes,
		college: true,
		seasons,
	};
};

// AWARDS RECORDS.
const DELIMITER = "~";
export const COLLEGE_CHAMPION_KEY = "champion";

export const collegeAwardsRecords = async (awardType: string) => {
	const awardsRows = await allCollegeAwards();
	const schools = await getSchools();

	// Newest awards first, as the pro page lists them; a conference's
	// awards all under one.
	const awardTypes: {
		name: string;
		shortName: string;
		maxNumTeams?: number;
	}[] = [];
	const seen = new Map<string, (typeof awardTypes)[number]>();
	for (const row of awardsRows.toReversed()) {
		for (const award of row.awards) {
			const info = seen.get(award.shortName);
			if (!info) {
				const name =
					award.group?.type === "conf"
						? award.shortName === NATIONAL_AWARDS.cpoy.shortName
							? "Conference Player of the Year"
							: award.shortName === NATIONAL_AWARDS.alc.shortName
								? "All-Conference"
								: award.name
						: award.name;
				const newInfo: (typeof awardTypes)[number] = {
					name,
					shortName: award.shortName,
				};
				if (award.numTeams !== undefined) {
					newInfo.maxNumTeams = award.numTeams;
				}
				seen.set(award.shortName, newInfo);
				awardTypes.push(newInfo);
			} else if (
				award.numTeams !== undefined &&
				award.numTeams > (info.maxNumTeams ?? 0)
			) {
				info.maxNumTeams = award.numTeams;
			}
		}
	}

	// Who won it, by pid: [season, school tid].
	const won = new Map<number, { season: number; tid: number }[]>();
	const add = (pid: number | undefined, season: number, tid: number) => {
		if (pid === undefined) {
			return;
		}
		won.set(pid, [...(won.get(pid) ?? []), { season, tid }]);
	};
	if (awardType === COLLEGE_CHAMPION_KEY) {
		for (const ss of await allSchoolSeasons()) {
			if (isNationalChampion(ss)) {
				for (const row of await getSchoolStats(ss.sid, ss.season)) {
					add(row.pid, ss.season, schoolTid(ss.sid));
				}
			}
		}
	} else {
		const parts = awardType.split(DELIMITER);
		const rank = parts.length > 1 ? Number.parseInt(parts.at(-1)!) : Number.NaN;
		const shortName = Number.isNaN(rank) ? awardType : parts[0]!;
		for (const row of awardsRows) {
			for (const award of row.awards) {
				if (award.shortName !== shortName) {
					continue;
				}
				if (award.numTeams === undefined) {
					const winner = award.winner[0];
					if (winner?.pid !== undefined) {
						add(winner.pid, row.season, winner.tid);
					}
					continue;
				}
				for (const [i, team] of award.winner.entries()) {
					if (!Number.isNaN(rank) && i + 1 !== rank) {
						continue;
					}
					for (const p of team) {
						if (p.pid !== undefined) {
							add(p.pid, row.season, p.tid);
						}
					}
				}
			}
		}
	}

	const playersCache = new PlayersCache();
	const records = [];
	for (const [pid, wins] of won) {
		const p = await playersCache.get(pid);
		if (!p) {
			continue;
		}
		const years = wins.map(({ season, tid }) => ({
			team: schools.get(sidOfTid(tid))?.abbrev ?? "???",
			season,
		}));
		const posCounts = new Map<string, number>();
		for (const { season } of wins) {
			const pos = posOf(p, season);
			if (pos) {
				posCounts.set(pos, (posCounts.get(pos) ?? 0) + 1);
			}
		}
		records.push({
			firstName: p.firstName,
			lastName: p.lastName,
			pid,
			count: wins.length,
			years,
			lastYear: Math.max(...years.map((y) => y.season)),
			// Done playing at any level.
			retired: p.retiredYear !== Infinity,
			hof: !!p.hof,
			pos: [...posCounts].sort((a, b) => b[1] - a[1])[0]?.[0],
			draft: p.draft,
		});
	}

	const awardTypeOptions = [
		{ key: COLLEGE_CHAMPION_KEY, label: "Won National Championship" },
		...awardTypes.flatMap((row) => {
			if (row.maxNumTeams !== undefined && row.maxNumTeams > 1) {
				return [
					...range(1, row.maxNumTeams + 1).map((rank) => ({
						key: `${row.shortName}${DELIMITER}${rank}`,
						label: `${helpers.ordinal(rank)} Team ${row.name}`,
					})),
					{ key: row.shortName, label: row.name },
				];
			}
			return [{ key: row.shortName, label: row.name }];
		}),
	];

	return {
		awardsRecords: addFirstNameShort(records),
		awardType,
		awardTypeOptions,
		awardTypes,
		college: true,
	};
};

// TEAM RECORDS.
const sumOf = <T>(rows: T[], f: (row: T) => number) =>
	rows.reduce((sum, row) => sum + f(row), 0);

type CollegeTeamRecord = ReturnType<typeof rowInfo> & {
	root: boolean;
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	sortValue: number;
};

const rowInfo = (
	tid: number,
	seasons: SchoolSeason[],
	awardsRows: Awards[],
) => {
	const seasonSet = new Set(seasons.map((ss) => ss.season));
	const lastOf = (rows: SchoolSeason[]) =>
		rows.length > 0 ? Math.max(...rows.map((ss) => ss.season)) : undefined;
	const tourney = seasons.filter((ss) => ss.tourneyRoundsWon >= 0);
	const finals = seasons.filter(
		(ss) => ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS - 1,
	);
	const titles = seasons.filter(isNationalChampion);
	const custom: Record<string, number> = {};
	let bestRecord = 0;
	let bestRecordConf = 0;
	for (const row of awardsRows) {
		if (!seasonSet.has(row.season)) {
			continue;
		}
		if (row.bestRecord === tid) {
			bestRecord += 1;
		}
		for (const bestTid of Object.values(row.bestRecordConfs)) {
			if (bestTid === tid) {
				bestRecordConf += 1;
			}
		}
		for (const award of row.awards) {
			if (typeof award.statRange === "number") {
				continue;
			}
			const tids =
				award.numTeams === undefined
					? [award.winner[0]?.tid]
					: award.winner.flat().map((p) => p.tid);
			for (const winnerTid of tids) {
				if (winnerTid === tid) {
					custom[award.shortName] = (custom[award.shortName] ?? 0) + 1;
				}
			}
		}
	}
	const won = sumOf(seasons, (ss) => ss.won);
	const lost = sumOf(seasons, (ss) => ss.lost);
	return {
		start:
			seasons.length > 0
				? Math.min(...seasons.map((ss) => ss.season))
				: undefined,
		end: lastOf(seasons),
		numSeasons: seasons.length,
		won,
		lost,
		tied: 0,
		otl: 0,
		pts: 0,
		ptsMax: 0,
		ptsPct: 0,
		winp: helpers.calcWinp({ won, lost }),
		playoffs: tourney.length,
		finals: finals.length,
		titles: titles.length,
		lastPlayoffs: lastOf(tourney),
		lastFinals: lastOf(finals),
		lastTitle: lastOf(titles),
		allStar: 0,
		allStarMVP: 0,
		bestRecord,
		bestRecordConf,
		bestRecordDiv: 0,
		custom,
	};
};

// The school this device's user coached in a season (userSidHistory).
export const userSidIn = (season: number) => {
	const history = getUserSidHistory();
	let sid: number | undefined;
	for (const entry of history) {
		if (entry.start <= season) {
			sid = entry.sid;
		}
	}
	return history.length > 0 ? sid : g.get("userSid");
};

export const collegeTeamRecords = async (
	byType: string,
	filter: "all" | "your_teams",
) => {
	const schools = [...(await getSchools()).values()].sort(
		(a, b) =>
			a.region.localeCompare(b.region) ||
			a.name.localeCompare(b.name) ||
			a.sid - b.sid,
	);
	const awardsRows = await allCollegeAwards();
	const bySid = Map.groupBy(await allSchoolSeasons(), (ss) => ss.sid);

	const awardTypes: { name: string; shortName: string }[] = [];
	const seenAwardTypes = new Set<string>();
	for (const row of awardsRows.toReversed()) {
		for (const award of row.awards) {
			if (
				typeof award.statRange === "number" ||
				seenAwardTypes.has(award.shortName)
			) {
				continue;
			}
			seenAwardTypes.add(award.shortName);
			awardTypes.push({
				name:
					award.group?.type === "conf"
						? award.shortName === NATIONAL_AWARDS.cpoy.shortName
							? "Conference Player of the Year"
							: "All-Conference"
						: award.name,
				shortName: award.shortName,
			});
		}
	}

	const rowOf = (s: School, seasons: SchoolSeason[], i: number) => {
		const tid = schoolTid(s.sid);
		const logo = schoolLogo(s);
		return {
			root: true,
			tid,
			abbrev: s.abbrev,
			region: s.region,
			name: s.name,
			imgURL: logo,
			imgURLSmall: s.imgURLSmall ?? logo,
			...rowInfo(tid, seasons, awardsRows),
			sortValue: i,
		};
	};

	let teams: CollegeTeamRecord[] = [];
	for (const s of schools) {
		const seasons = (bySid.get(s.sid) ?? []).filter(
			(ss) => filter === "all" || userSidIn(ss.season) === s.sid,
		);
		if (seasons.length === 0) {
			continue;
		}
		teams.push(rowOf(s, seasons, teams.length));
	}

	if (byType === "by_conf") {
		const confOf = new Map(schools.map((s) => [schoolTid(s.sid), s.cid]));
		teams = confsList()
			.filter((conf) => !conf.retired)
			.map((conf, i) => {
				const rows = teams.filter((t) => confOf.get(t.tid) === conf.cid);
				const won = sumOf(rows, (t) => t.won);
				const lost = sumOf(rows, (t) => t.lost);
				const custom: Record<string, number> = {};
				for (const t of rows) {
					for (const [key, value] of Object.entries(t.custom)) {
						custom[key] = (custom[key] ?? 0) + value;
					}
				}
				const starts = rows.map((t) => t.start!).filter((x) => x !== undefined);
				const ends = rows.map((t) => t.end!).filter((x) => x !== undefined);
				const maxOf = (values: (number | undefined)[]) => {
					const defined = values.filter((x) => x !== undefined);
					return defined.length > 0 ? Math.max(...defined) : undefined;
				};
				const start = starts.length > 0 ? Math.min(...starts) : undefined;
				const end = ends.length > 0 ? Math.max(...ends) : undefined;
				return {
					root: true,
					tid: -1,
					abbrev: conf.abbrev,
					region: conf.name,
					name: conf.name,
					start,
					end,
					numSeasons:
						start !== undefined && end !== undefined ? 1 + end - start : 0,
					won,
					lost,
					tied: 0,
					otl: 0,
					pts: 0,
					ptsMax: 0,
					ptsPct: 0,
					winp: helpers.calcWinp({ won, lost }),
					playoffs: sumOf(rows, (t) => t.playoffs),
					finals: sumOf(rows, (t) => t.finals),
					titles: sumOf(rows, (t) => t.titles),
					lastPlayoffs: maxOf(rows.map((t) => t.lastPlayoffs)),
					lastFinals: maxOf(rows.map((t) => t.lastFinals)),
					lastTitle: maxOf(rows.map((t) => t.lastTitle)),
					allStar: 0,
					allStarMVP: 0,
					bestRecord: sumOf(rows, (t) => t.bestRecord),
					bestRecordConf: sumOf(rows, (t) => t.bestRecordConf),
					bestRecordDiv: 0,
					custom,
					sortValue: i,
				};
			});
	}

	return {
		awardTypes,
		byType: byType === "by_conf" ? "by_conf" : "by_team",
		college: true,
		filter,
		teams,
		ties: false,
		otl: false,
		usePts: false,
	};
};
