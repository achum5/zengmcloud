import { collegeAwardBrandName } from "../../../common/collegeBrands.ts";
import {
	rowOfCollegeAwards,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import type { SchoolSeason } from "../../../common/collegeTypes.ts";
import {
	defaultAwards,
	defaultAwardsBasketball,
} from "../../../common/defaultGameAttributes.ts";
import { schoolSeasonsNow } from "./read.ts";
import type {
	Award,
	AwardInfoIndividual,
	Awards,
	Conditions,
	GameAttributesLeague,
	PlayerAwardBuiltIn,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { doAwards } from "../awards/doAwards.ts";
import { advStats } from "../../util/advStats.ts";
import { NATIONAL_AWARDS } from "./awardNames.ts";
import { updateAwards } from "../awards/updateAwards.ts";
import type { PlayerAwardAs } from "../awards/awardsByPlayer.ts";

// THE COLLEGE SEASON'S AWARDS: BBGM's (awards/doAwards.ts, voted by its
// formulas over the college lines) under college names, plus each
// conference's player of the year and all-conference team, as a BBGM league
// with conference awards has them (Alex's stage 19 card). Given when the
// regular season is over, as the real ones are announced before the
// tournaments; the national tournament's Most Outstanding Player and each
// conference tournament's MVP join them after their finals (addCollegeMop).
// Kept as rows of the pro awards store, keyed apart from the pro seasons (the
// winners' tids are their schools'), and on the winners' own award lists
// under names no pro award has (collegePlayerAwardAs).

export { NATIONAL_AWARDS };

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
// names instead, collegePlayerAwardAs): rank 1 the winner of an individual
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

const pct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0;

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

const names = (info: { shortName: string; name: string }) => ({
	shortName: info.shortName,
	name: info.name,
});
const { actAs: _mvpActAs, ...confMvp } = defaultAwards.mvp;

// BBGM's awards (defaultGameAttributes.ts, its formulas as they are) under
// the college names, in the order the season's row keeps them: the national
// awards, then each conference's Player of the Year, then each one's
// all-conference team (BBGM's conference awards, group "conf").
export const COLLEGE_AWARD_SETTINGS: GameAttributesLeague["awards"] = [
	{ ...defaultAwards.mvp, ...names(NATIONAL_AWARDS.poy) },
	{ ...defaultAwardsBasketball.dpoy, ...names(NATIONAL_AWARDS.dpoy) },
	{ ...defaultAwardsBasketball.roy, ...names(NATIONAL_AWARDS.foy) },
	{ ...defaultAwardsBasketball.smoy, ...names(NATIONAL_AWARDS.smoy) },
	{ ...defaultAwardsBasketball.mip, ...names(NATIONAL_AWARDS.mip) },
	{ ...defaultAwards.all, ...names(NATIONAL_AWARDS.aa), numTeams: 3 },
	{
		...defaultAwardsBasketball.def,
		...names(NATIONAL_AWARDS.def),
		numTeams: 2,
	},
	{ ...defaultAwards.alr, ...names(NATIONAL_AWARDS.af), numTeams: 2 },
	{ ...confMvp, ...names(NATIONAL_AWARDS.cpoy), group: "conf" },
	{
		...defaultAwards.all,
		...names(NATIONAL_AWARDS.alc),
		numTeams: 1,
		group: "conf",
	},
];

// The settings a season is voted with: the national awards under the file's
// names (collegeBrands), if it has them.
export const collegeAwardSettings = (): GameAttributesLeague["awards"] =>
	COLLEGE_AWARD_SETTINGS.map((award) => ({
		...award,
		name: collegeAwardBrandName(g.get("collegeBrands"), {
			shortName: award.shortName,
			name: award.name,
			group: award.group,
		}),
	}));

// The postseason MVPs' names on a winner's award list, as postseason.ts
// writes them from the bracket's name.
export const nationalTourneyName = () =>
	g.get("collegeTourneyName") || "National Tournament";
export const mopAwardType = () =>
	`${nationalTourneyName()} Most Outstanding Player`;
export const confTourneyMvpType = (cid: number) =>
	`${(g.get("collegeConfs") ?? []).find((conf) => conf.cid === cid)?.name ?? "Conference"} Tournament MVP`;

const confAbbrev = (cid: number) =>
	(g.get("collegeConfs") ?? []).find((conf) => conf.cid === cid)?.abbrev;

// What goes on a winner's own award list (updatePlayerAwards' playerAwardAs):
// names no pro award has, so no pro count takes a college award for a pro
// one; with the news value of each, as the pros' (a national award is big
// news, a team or a conference's award less, an all-conference team none).
// The runners-up of an individual award aren't kept.
export const collegePlayerAwardAs: PlayerAwardAs = (award) => {
	if (award.type !== undefined || award.rank === undefined) {
		return;
	}
	const cid = award.group?.type === "conf" ? award.group.cid : undefined;
	const info = Object.values(NATIONAL_AWARDS).find(
		(info) => info.shortName === award.shortName,
	);
	const playerAward =
		info && "playerAward" in info ? info.playerAward : award.name;
	if (award.numTeams === undefined) {
		if (award.rank !== 1) {
			return;
		}
		if (award.shortName === NATIONAL_AWARDS.mop.shortName) {
			return { award: { type: mopAwardType() }, score: 20 };
		}
		if (
			cid !== undefined &&
			award.shortName === NATIONAL_AWARDS.ctmvp.shortName
		) {
			return { award: { type: confTourneyMvpType(cid) }, score: 10 };
		}
		if (cid !== undefined) {
			return {
				award: { type: `${confAbbrev(cid)} Player of the Year` },
				score: 10,
			};
		}
		return { award: { type: playerAward }, score: 20 };
	}
	if (cid !== undefined) {
		return { award: { type: `All-${confAbbrev(cid)} Team` }, score: 0 };
	}
	const i = award.rank - 1;
	return {
		award: {
			type: `${TEAM_WORDS[i] ?? `${i + 1}th`} Team ${playerAward}`,
		},
		score: 10,
	};
};

// A college season's awards: a row of the pro awards store, keyed apart
// (common/college.ts collegeAwardsKey), read and written with its real
// season.
const getRow = (season: number) => idb.merged.awards.getCollege(season);
const putRow = (row: Awards) => idb.cache.awards.put(rowOfCollegeAwards(row));

// The regular season is over: the season's awards, by BBGM's doAwards over
// the schools. Once a season (the conference tournaments' MVPs may already be
// there).
export const doCollegeAwards = async (
	season: number,
	conditions: Conditions = {},
) => {
	const existing = await getRow(season);
	// (The postseason MVPs, statRange a number, may be there already.)
	if (existing?.awards.some((award) => typeof award.statRange !== "number")) {
		return;
	}
	const schoolSeasons = await schoolSeasonsNow(season);
	if (!schoolSeasons.some((ss) => ss.won + ss.lost > 0)) {
		return;
	}
	// Everyone's advanced stats as of now, as the pros' are when theirs are
	// given (after a night only those who played have theirs worked out).
	await advStats({ college: true });
	await doAwards(conditions, {
		level: "college",
		season,
		awards: collegeAwardSettings(),
		bestRecords: { ...bestRecords(schoolSeasons), bestRecordDivs: {} },
		playerAwardAs: collegePlayerAwardAs,
		put: (row) =>
			putRow({ ...row, awards: [...row.awards, ...(existing?.awards ?? [])] }),
	});
};

// GOD MODE: a season's awards edited (Edit Award Winners), as the pros'
// (awards/updateAwards.ts).
export const updateCollegeAwards = (
	season: number,
	awards: Awards["awards"],
	conditions: Conditions = {},
) =>
	updateAwards({ season, awards }, conditions, {
		playerAwardAs: collegePlayerAwardAs,
	});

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
