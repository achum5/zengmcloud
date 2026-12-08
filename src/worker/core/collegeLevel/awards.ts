import { collegeAwardBrandName } from "../../../common/collegeBrands.ts";
import {
	rowOfCollegeAwards,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import type {
	CollegeLine,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import {
	getCollegeSeasonLines,
	getSchoolTeamStats,
	schoolSeasonsNow,
	sumSchoolStats,
} from "./read.ts";
import type {
	Award,
	AwardInfoIndividual,
	AwardInfoTeam,
	AwardPlayer,
	Awards,
	PlayerAwardBuiltIn,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { logAward } from "./events.ts";
import { collegeLevelPlayers } from "./players.ts";

// THE COLLEGE SEASON'S AWARDS (Alex's stage 19 card: BBGM's set under college
// names, plus each conference's player of the year and all-conference team).
// Given when the regular season is over, as the real ones are announced
// before the tournaments; the national tournament's Most Outstanding Player
// joins them after the title game. Kept as rows of the pro awards store,
// keyed apart from the pro seasons (the winners' tids are their schools'), and on
// the winners' own award lists under names no pro award has.

type StatLine = CollegeLine;

// College stat lines have no advanced stats to vote on, so: value is a
// player's efficiency (PER, college average 15) above a replacement level
// over the minutes he played, per game his school played; worth more in a
// stronger conference. Winning counts, as it does for BBGM's MVP.
const REPLACEMENT_PER = 11;
const TIER_FACTOR: Record<number, number> = { 1: 1, 2: 0.92, 3: 0.82, 4: 0.72 };

const efficiency = (s: StatLine) =>
	s.pts +
	s.orb +
	s.drb +
	s.ast +
	s.stl +
	s.blk -
	(s.fga - s.fg) -
	(s.fta - s.ft) -
	s.tov;

type Candidate = {
	pid: number;
	tid: number;
	cid: number;
	s: StatLine;
	freshman: boolean;
	bench: boolean;
	// Share of his school's games he played.
	gpFrac: number;
	mpg: number;
	per: number;
	score: number;
	defScore: number;
	mipScore: number | undefined;
	statOverrides: NonNullable<AwardPlayer["statOverrides"]>;
};

const perGame = (s: StatLine) => {
	const gp = Math.max(1, s.gp);
	return {
		pts: s.pts / gp,
		trb: (s.orb + s.drb) / gp,
		ast: s.ast / gp,
		blk: s.blk / gp,
		stl: s.stl / gp,
	};
};

export const NATIONAL_AWARDS = {
	poy: {
		shortName: "POY",
		name: "Player of the Year",
		playerAward: "College Player of the Year",
	},
	dpoy: {
		shortName: "DPOY",
		name: "Defensive Player of the Year",
		playerAward: "College Defensive Player of the Year",
	},
	foy: {
		shortName: "FOY",
		name: "Freshman of the Year",
		playerAward: "College Freshman of the Year",
	},
	smoy: {
		shortName: "SMOY",
		name: "Sixth Man of the Year",
		playerAward: "College Sixth Man of the Year",
	},
	mip: {
		shortName: "MIP",
		name: "Most Improved Player",
		playerAward: "College Most Improved Player",
	},
	mop: {
		shortName: "MOP",
		name: "Most Outstanding Player",
	},
	// Each conference tournament's MVP (grouped by conference), as BBGM's
	// conference finals MVPs.
	ctmvp: {
		shortName: "CTMVP",
		name: "Conference Tournament MVP",
	},
	aa: {
		shortName: "AA",
		name: "All-America",
		playerAward: "All-America",
	},
	def: {
		shortName: "DEF",
		name: "All-Defensive",
		playerAward: "College All-Defensive",
	},
	af: {
		shortName: "AF",
		name: "All-Freshman",
		playerAward: "All-Freshman",
	},
	cpoy: {
		shortName: "CPOY",
		name: "Player of the Year",
	},
	alc: {
		shortName: "ALC",
		name: "All-Conference",
	},
} as const;

const TEAM_WORDS = ["First", "Second", "Third", "Fourth", "Fifth"];

// An award as a column or a choice of the records pages: every
// conference's Player of the Year under one name.
export const collegeAwardTypeName = (
	award: Pick<Award, "group" | "name" | "shortName">,
) =>
	award.group?.type === "conf" &&
	award.shortName === NATIONAL_AWARDS.cpoy.shortName
		? "Conference Player of the Year"
		: award.name;

// The winners of a list of college awards rows, by pid, as BBGM's players
// carry the awards of the awards store (their own lists hold the college
// names instead, playerAwardTypes): rank 1 the winner of an individual
// award, the team's number in a team award.
const ACT_AS: Record<string, "mvp" | "roy" | undefined> = {
	[NATIONAL_AWARDS.poy.shortName]: "mvp",
	[NATIONAL_AWARDS.foy.shortName]: "roy",
};

export const collegeAwardsByPid = (rows: Awards[]) => {
	const out = new Map<number, PlayerAwardBuiltIn[]>();
	for (const row of rows) {
		for (const [index, award] of row.awards.entries()) {
			const add = (pid: number | undefined, rank: number) => {
				if (pid === undefined) {
					return;
				}
				const list = out.getOrInsert(pid, []);
				list.push({
					season: row.season,
					name: award.name,
					shortName: award.shortName,
					index,
					rank,
					group: award.group,
					...(award.numTeams === undefined ? {} : { numTeams: award.numTeams }),
					// The national Player and Freshman of the Year act as BBGM's
					// MVP and ROY do (Most's "Without an MVP", Hall of Fame MVPs).
					...(award.group === undefined && ACT_AS[award.shortName]
						? { actAs: ACT_AS[award.shortName] }
						: {}),
				} as PlayerAwardBuiltIn);
			};
			if (award.numTeams === undefined) {
				for (const [i, p] of award.winner.entries()) {
					add(p.pid, i + 1);
				}
			} else {
				for (const [i, team] of award.winner.entries()) {
					for (const p of team) {
						add(p.pid, i + 1);
					}
				}
			}
		}
	}
	return out;
};

// The best `n`, best first.
const top = (
	candidates: Candidate[],
	key: (c: Candidate) => number | undefined,
	n: number,
) =>
	candidates
		.filter((c) => key(c) !== undefined)
		.sort((a, b) => key(b)! - key(a)! || a.pid - b.pid)
		.slice(0, n);

const winnerOf = (c: Candidate, score: number): AwardPlayer => ({
	pid: c.pid,
	tid: c.tid,
	statOverrides: { ...c.statOverrides, score },
});

const individual = (
	info: { shortName: string; name: string },
	showStats: "offense" | "defense",
	candidates: Candidate[],
	key: (c: Candidate) => number | undefined,
	extra: Partial<AwardInfoIndividual> = {},
): AwardInfoIndividual => ({
	shortName: info.shortName,
	name: collegeAwardBrandName(g.get("collegeBrands"), info),
	formula: "",
	showStats,
	...extra,
	winner: top(candidates, key, 5).map((c) => winnerOf(c, key(c)!)),
});

const teams = (
	info: { shortName: string; name: string },
	showStats: "offense" | "defense",
	numTeams: number,
	candidates: Candidate[],
	key: (c: Candidate) => number | undefined,
	extra: Partial<AwardInfoTeam> = {},
): AwardInfoTeam => {
	const best = top(candidates, key, 5 * numTeams);
	const winner: AwardInfoTeam["winner"] = [];
	for (let i = 0; i < numTeams; i++) {
		winner.push(best.slice(5 * i, 5 * i + 5).map((c) => winnerOf(c, key(c)!)));
	}
	return {
		shortName: info.shortName,
		name: collegeAwardBrandName(g.get("collegeBrands"), info),
		formula: "",
		showStats,
		numTeams,
		...extra,
		winner,
	};
};

const pct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0;

// A season's college lines (collegeLevel/stats.ts).
const statRows = (season: number) => getCollegeSeasonLines(season);

// Everyone who played this season, scored for every award.
export const collegeAwardCandidates = async (
	season: number,
	schoolSeasons: SchoolSeason[],
) => {
	const rows = await statRows(season);
	const prevRows = new Map(
		(await statRows(season - 1)).map((row) => [row.pid, row]),
	);
	const ssBySid = new Map(schoolSeasons.map((ss) => [sidOfTid(ss.tid), ss]));
	const tiers = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.tier]),
	);
	const year0s = new Map<number, number>();
	for (const p of await collegeLevelPlayers()) {
		if (p.school) {
			year0s.set(p.pid, p.school.year0);
		}
	}

	const lines = rows;
	let effSum = 0;
	let minSum = 0;
	for (const s of lines) {
		effSum += efficiency(s);
		minSum += s.min;
	}
	const avgEff = minSum > 0 && effSum > 0 ? effSum / minSum : 1;
	const perOf = (s: StatLine) =>
		s.min > 0 ? (15 * efficiency(s)) / s.min / avgEff : 0;

	// Points allowed a game, the league's and each school's (its team stats).
	const teamStats = await getSchoolTeamStats(season);
	const oppPtsOf = (sid: number) => sumSchoolStats(teamStats.get(sid)).oppPts!;
	let oppPts = 0;
	let gp = 0;
	for (const ss of schoolSeasons) {
		oppPts += oppPtsOf(sidOfTid(ss.tid));
		gp += ss.won + ss.lost;
	}
	const avgOppPts = gp > 0 ? oppPts / gp : 0;

	const candidates: Candidate[] = [];
	for (const s of lines) {
		const ss = ssBySid.get(s.sid);
		if (!ss || ss.won + ss.lost === 0 || s.gp === 0) {
			continue;
		}
		const gpFrac = s.gp / (ss.won + ss.lost);
		// Played at least half his school's games, as voters ask.
		if (gpFrac < 0.5) {
			continue;
		}
		const tier = TIER_FACTOR[tiers.get(ss.cid) ?? 4] ?? 0.72;
		const per = perOf(s);
		const mpg = s.min / s.gp;
		const winp = pct(ss.won, ss.lost);
		const value =
			(Math.max(0, per - REPLACEMENT_PER) * s.min) / (40 * (ss.won + ss.lost));
		const score = (tier * value) / 10 + 0.5 * winp;

		const teamDefense =
			ss.won + ss.lost > 0
				? (avgOppPts - oppPtsOf(s.sid) / (ss.won + ss.lost)) / 6
				: 0;
		const defScore =
			mpg >= 15
				? (tier * (s.blk + 1.3 * s.stl + 0.25 * s.drb)) / (ss.won + ss.lost) +
					teamDefense +
					1.2 * winp
				: Number.NEGATIVE_INFINITY;

		const pg = perGame(s);
		const prev = prevRows.get(s.pid);
		let mipScore: number | undefined;
		if (prev && prev.gp >= 10) {
			const prevPg = perGame(prev);
			mipScore =
				pg.pts +
				pg.trb +
				pg.ast +
				per -
				(prevPg.pts + prevPg.trb + prevPg.ast + perOf(prev));
		}

		candidates.push({
			pid: s.pid,
			tid: schoolTid(s.sid),
			cid: ss.cid,
			s,
			freshman: year0s.get(s.pid) === season,
			bench: s.gs < s.gp / 2,
			gpFrac,
			mpg,
			per,
			score,
			defScore,
			mipScore,
			statOverrides: { score, ...pg, per },
		});
	}
	return candidates;
};

// The best conference record in each conference (its tournament's top seed,
// ties broken as the standings break them), and the best record in the
// country.
const bestRecords = (schoolSeasons: SchoolSeason[]) => {
	const order = (rows: SchoolSeason[], conf: boolean) =>
		rows.toSorted(
			(a, b) =>
				(conf ? (a.confSeed ?? 1000) - (b.confSeed ?? 1000) : 0) ||
				(conf ? pct(b.wonConf, b.lostConf) - pct(a.wonConf, a.lostConf) : 0) ||
				pct(b.won, b.lost) - pct(a.won, a.lost) ||
				b.won - a.won ||
				sidOfTid(a.tid) - sidOfTid(b.tid),
		)[0];
	const bestRecordConfs: Record<string, number> = {};
	for (const cid of new Set(schoolSeasons.map((ss) => ss.cid))) {
		const best = order(
			schoolSeasons.filter((ss) => ss.cid === cid),
			true,
		);
		if (best) {
			bestRecordConfs[cid] = schoolTid(sidOfTid(best.tid));
		}
	}
	const best = order(schoolSeasons, false);
	return {
		bestRecord: best ? schoolTid(sidOfTid(best.tid)) : -1,
		bestRecordConfs,
	};
};

export const makeCollegeAwards = (
	season: number,
	candidates: Candidate[],
	schoolSeasons: SchoolSeason[],
): Awards => {
	const A = NATIONAL_AWARDS;
	const awards: Award[] = [
		individual(A.poy, "offense", candidates, (c) => c.score, { actAs: "mvp" }),
		individual(A.dpoy, "defense", candidates, (c) =>
			Number.isFinite(c.defScore) ? c.defScore : undefined,
		),
		individual(
			A.foy,
			"offense",
			candidates,
			(c) => (c.freshman ? c.score : undefined),
			{ rookie: true, actAs: "roy" },
		),
		individual(
			A.smoy,
			"offense",
			candidates,
			(c) => (c.bench ? c.score : undefined),
			{ bench: true },
		),
		individual(A.mip, "offense", candidates, (c) => c.mipScore, { mip: true }),
		teams(A.aa, "offense", 3, candidates, (c) => c.score),
		teams(A.def, "defense", 2, candidates, (c) =>
			Number.isFinite(c.defScore) ? c.defScore : undefined,
		),
		teams(
			A.af,
			"offense",
			2,
			candidates,
			(c) => (c.freshman ? c.score : undefined),
			{ rookie: true },
		),
	];
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	for (const conf of confs) {
		const inConf = candidates.filter((c) => c.cid === conf.cid);
		if (inConf.length === 0) {
			continue;
		}
		const group = { type: "conf" as const, cid: conf.cid };
		awards.push(
			individual(A.cpoy, "offense", inConf, (c) => c.score, { group }),
		);
	}
	for (const conf of confs) {
		const inConf = candidates.filter((c) => c.cid === conf.cid);
		if (inConf.length === 0) {
			continue;
		}
		const group = { type: "conf" as const, cid: conf.cid };
		awards.push(teams(A.alc, "offense", 1, inConf, (c) => c.score, { group }));
	}
	return {
		season,
		...bestRecords(schoolSeasons),
		bestRecordDivs: {},
		awards,
	};
};

// The postseason MVPs' names on a winner's award list, as postseason.ts
// writes them from the bracket's name.
export const nationalTourneyName = () =>
	g.get("collegeTourneyName") || "National Tournament";
export const mopAwardType = () =>
	`${nationalTourneyName()} Most Outstanding Player`;
export const confTourneyMvpType = (cid: number) =>
	`${(g.get("collegeConfs") ?? []).find((conf) => conf.cid === cid)?.name ?? "Conference"} Tournament MVP`;

// What goes on a winner's own award list: names no pro award has.
export const playerAwardTypes = (award: Award) => {
	const out: { pid: number; type: string }[] = [];
	const confAbbrev =
		award.group?.type === "conf"
			? (g.get("collegeConfs") ?? []).find(
					(conf) =>
						award.group?.type === "conf" && conf.cid === award.group.cid,
				)?.abbrev
			: undefined;
	if (award.numTeams === undefined) {
		const pid = award.winner[0]?.pid;
		if (pid === undefined) {
			return out;
		}
		if (award.shortName === NATIONAL_AWARDS.mop.shortName) {
			out.push({ pid, type: mopAwardType() });
			return out;
		}
		if (
			award.shortName === NATIONAL_AWARDS.ctmvp.shortName &&
			award.group?.type === "conf"
		) {
			out.push({ pid, type: confTourneyMvpType(award.group.cid) });
			return out;
		}
		const info = Object.values(NATIONAL_AWARDS).find(
			(info) => info.shortName === award.shortName,
		);
		const type =
			confAbbrev !== undefined
				? `${confAbbrev} Player of the Year`
				: info && "playerAward" in info
					? info.playerAward
					: award.name;
		out.push({ pid, type });
		return out;
	}
	for (const [i, team] of award.winner.entries()) {
		for (const p of team) {
			if (p.pid === undefined) {
				continue;
			}
			const info = Object.values(NATIONAL_AWARDS).find(
				(info) => info.shortName === award.shortName,
			);
			const type =
				confAbbrev !== undefined
					? `All-${confAbbrev} Team`
					: `${TEAM_WORDS[i] ?? `${i + 1}th`} Team ${
							info && "playerAward" in info ? info.playerAward : award.name
						}`;
			out.push({ pid: p.pid, type });
		}
	}
	return out;
};

// A college season's awards: a row of the pro awards store, keyed apart
// (common/college.ts collegeAwardsKey), read and written with its real
// season.
const getRow = (season: number) => idb.merged.awards.getCollege(season);
const putRow = (row: Awards) => idb.cache.awards.put(rowOfCollegeAwards(row));

// The regular season is over: the season's awards. Once a season (the
// national tournament's MOP may already be there).
export const doCollegeAwards = async (season: number) => {
	const existing = await getRow(season);
	// (The postseason MVPs, statRange a number, may be there already.)
	if (existing?.awards.some((award) => typeof award.statRange !== "number")) {
		return;
	}
	const schoolSeasons = await schoolSeasonsNow(season);
	const candidates = await collegeAwardCandidates(season, schoolSeasons);
	if (candidates.length === 0) {
		return;
	}
	const row = makeCollegeAwards(season, candidates, schoolSeasons);
	const made = [...row.awards];
	if (existing) {
		row.awards.push(...existing.awards);
	}
	await putRow(row);

	await giveAwards(season, made);
};

// The news value of an award, as the pros': a national award is big news,
// a team or a conference's award less, an all-conference team none.
const awardScore = (award: Award) =>
	award.group
		? award.numTeams === undefined
			? 10
			: 0
		: award.numTeams === undefined
			? 20
			: 10;

// Onto the winners' award lists, with the news.
const giveAwards = async (season: number, awards: Award[]) => {
	const byPid = new Map<number, { type: string; award: Award }[]>();
	for (const award of awards) {
		for (const { pid, type } of playerAwardTypes(award)) {
			byPid.set(pid, [...(byPid.get(pid) ?? []), { type, award }]);
		}
	}
	for (const [pid, types] of byPid) {
		const p = await idb.cache.players.get(pid);
		if (!p) {
			continue;
		}
		for (const { type, award } of types) {
			p.awards.push({ season, type });
			const tid = winnerTid(award, pid);
			if (tid !== undefined) {
				await logAward(p, sidOfTid(tid), type, {
					team: award.numTeams !== undefined,
					score: awardScore(award),
				});
			}
		}
		await idb.cache.players.put(p);
	}
};

const winnerTid = (award: Award, pid: number) =>
	award.numTeams === undefined
		? award.winner.find((p) => p.pid === pid)?.tid
		: award.winner.flat().find((p) => p.pid === pid)?.tid;

// GOD MODE: a season's awards edited (Edit Award Winners). The winners
// taken off lose the award from their lists, the new ones get it, with the
// news, as the pros' updateAwards.
export const updateCollegeAwards = async (season: number, awards: Award[]) => {
	const old = await getRow(season);
	if (!old) {
		throw new Error("No college awards for this season");
	}
	const key = (pid: number, type: string) => `${pid}|${type}`;
	const count = (list: Award[]) => {
		const out = new Map<string, number>();
		for (const award of list) {
			for (const { pid, type } of playerAwardTypes(award)) {
				out.set(key(pid, type), (out.get(key(pid, type)) ?? 0) + 1);
			}
		}
		return out;
	};
	const before = count(old.awards);
	const after = count(awards);

	await putRow({ ...old, awards });

	// Taken off.
	for (const [k, n] of before) {
		let remove = n - (after.get(k) ?? 0);
		if (remove <= 0) {
			continue;
		}
		const [pidText, type] = k.split("|") as [string, string];
		const p = await idb.cache.players.get(Number(pidText));
		if (!p) {
			continue;
		}
		p.awards = p.awards.filter((a) => {
			if (remove > 0 && a.season === season && a.type === type) {
				remove -= 1;
				return false;
			}
			return true;
		});
		await idb.cache.players.put(p);
	}

	// Given: each award only for the winners new to it.
	const added: Award[] = [];
	for (const award of awards) {
		const fresh = playerAwardTypes(award).filter(({ pid, type }) => {
			const k = key(pid, type);
			const n = before.get(k) ?? 0;
			if (n > 0) {
				before.set(k, n - 1);
				return false;
			}
			return true;
		});
		if (fresh.length === 0) {
			continue;
		}
		const pids = new Set(fresh.map((row) => row.pid));
		added.push(
			award.numTeams === undefined
				? { ...award, winner: award.winner.filter((p) => pids.has(p.pid!)) }
				: {
						...award,
						winner: award.winner.map((team) =>
							team.filter((p) => p.pid !== undefined && pids.has(p.pid)),
						),
					},
		);
	}
	await giveAwards(season, added);
};

// The national title game is played: its Most Outstanding Player; or a
// conference tournament's final, its MVP (cid).
export const addCollegeMop = async (
	season: number,
	mop: {
		pid: number;
		sid: number;
		score: number;
		pts: number;
		trb: number;
		ast: number;
	},
	cid?: number,
) => {
	const row: Awards = (await getRow(season)) ?? {
		season,
		bestRecord: -1,
		bestRecordConfs: {},
		bestRecordDivs: {},
		awards: [],
	};
	const info = cid === undefined ? NATIONAL_AWARDS.mop : NATIONAL_AWARDS.ctmvp;
	const award: AwardInfoIndividual = {
		shortName: info.shortName,
		name: info.name,
		formula: "",
		showStats: "offense",
		statRange: -1,
		...(cid === undefined ? {} : { group: { type: "conf" as const, cid } }),
		winner: [
			{
				pid: mop.pid,
				tid: schoolTid(mop.sid),
				statOverrides: {
					score: mop.score,
					pts: mop.pts,
					trb: mop.trb,
					ast: mop.ast,
				},
			},
		],
	};
	await putRow({
		...row,
		awards: [
			...row.awards.filter(
				(a) =>
					a.shortName !== award.shortName ||
					(a.group?.type === "conf" ? a.group.cid : undefined) !== cid,
			),
			award,
		],
	});
};
