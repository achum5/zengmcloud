import { sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { PHASE } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import {
	getAllSchoolPoints,
	getAllSchoolSeasons,
	getSchools,
	getSchoolStats,
} from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { firstCollegeSeason, seasonStatRows } from "./collegeStats.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";

// The college level on Frivolities' team season lists (Best Teams, Worst
// Championship Teams, ...): school seasons in the shape of the pros' rows.
// The playoffs are the national tournament; a season counts once its
// tournament is over. No team ovr (schools have none kept by season).

const LIMIT = 100;

type Most = { value: number; roundsWonText?: string; avgAge?: number };

// Every school season, the current one too.
const allSchoolSeasons = async () =>
	(await getAllSchoolSeasons()).filter(
		(ss) => ss.season >= firstCollegeSeason() && ss.won + ss.lost > 0,
	);

// Minutes-weighted average age of the school's players that season, as the
// pros' avgAge.
const avgAgeOf = async (ss: SchoolSeason) => {
	const lines = await getSchoolStats(sidOfTid(ss.tid), ss.season);
	const players = await idb.merged.players.getAll({
		pids: lines.map((row) => row.pid),
	});
	const bornByPid = new Map(players.map((p) => [p.pid, p.born.year]));
	let sum = 0;
	let min = 0;
	for (const row of lines) {
		const born = bornByPid.get(row.pid);
		const rowMin = row.min;
		if (born !== undefined && rowMin > 0) {
			sum += (ss.season - born) * rowMin;
			min += rowMin;
		}
	}
	return min > 0 ? sum / min : undefined;
};

const TITLES: Record<string, { title: string; description?: string }> = {
	best: { title: "Best Teams" },
	worst: { title: "Worst Teams" },
	best_non_playoff: {
		title: "Best Non-Tournament Teams",
		description:
			"These are the best seasons from schools that did not make the national tournament.",
	},
	worst_playoff: {
		title: "Worst Tournament Teams",
		description:
			"These are the worst seasons from schools that somehow made the national tournament.",
	},
	worst_finals: {
		title: "Worst Title Game Teams",
		description:
			"These are the worst seasons from schools that somehow made the title game.",
	},
	worst_champ: {
		title: "Worst Championship Teams",
		description:
			"These are the worst seasons from schools that somehow won the title.",
	},
	old_champ: {
		title: "Oldest Championship Teams",
		description: "These are oldest schools that won the title.",
	},
	young_champ: {
		title: "Youngest Championship Teams",
		description: "These are youngest schools that won the title.",
	},
};

export const collegeTeamSeasons = async (type: string) => {
	const info = TITLES[type];
	if (!info) {
		throw new Error(`Unknown type "${type}"`);
	}

	const season = g.get("season");
	const over = (ss: SchoolSeason) =>
		ss.season < season || g.get("phase") > PHASE.PLAYOFFS;
	const winp = (ss: SchoolSeason) => helpers.calcWinp(ss);
	const roundsText = (ss: SchoolSeason) =>
		helpers.upperCaseFirstLetter(schoolRoundsWonText(ss));
	const inTourney = (ss: SchoolSeason) => ss.playoffRoundsWon >= 0;
	const champ = (ss: SchoolSeason) =>
		ss.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS;

	let getValue: (ss: SchoolSeason) => Most | undefined;
	const extraCols: {
		key: string | [string, string];
		keySort?: string;
		colName: string;
	}[] = [];
	const seedCol = { key: "seed", colName: "Seed" };
	const roundsCol = {
		key: ["most", "roundsWonText"] as [string, string],
		keySort: "playoffRoundsWon",
		colName: "Rounds Won",
	};
	if (type === "best") {
		extraCols.push(seedCol, roundsCol);
		getValue = (ss) => ({ value: winp(ss), roundsWonText: roundsText(ss) });
	} else if (type === "worst") {
		getValue = (ss) => ({ value: -winp(ss) });
	} else if (type === "best_non_playoff") {
		getValue = (ss) => (inTourney(ss) ? undefined : { value: winp(ss) });
	} else if (type === "worst_playoff") {
		extraCols.push(seedCol, roundsCol);
		getValue = (ss) =>
			inTourney(ss)
				? { value: -winp(ss), roundsWonText: roundsText(ss) }
				: undefined;
	} else if (type === "worst_finals") {
		extraCols.push(seedCol, roundsCol);
		getValue = (ss) =>
			ss.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS - 1
				? { value: -winp(ss), roundsWonText: roundsText(ss) }
				: undefined;
	} else if (type === "worst_champ") {
		extraCols.push(seedCol);
		getValue = (ss) => (champ(ss) ? { value: -winp(ss) } : undefined);
	} else {
		extraCols.push({ key: ["most", "avgAge"], colName: "AvgAge" }, seedCol);
		getValue = (ss) => (champ(ss) ? { value: 0 } : undefined);
	}

	let picked: { ss: SchoolSeason; most: Most }[] = [];
	for (const ss of await allSchoolSeasons()) {
		if (!over(ss)) {
			continue;
		}
		const most = getValue(ss);
		if (most) {
			picked.push({ ss, most });
		}
	}

	// The champions' ages (one a season, so cheap to work out).
	if (type === "old_champ" || type === "young_champ") {
		const withAge = [];
		for (const row of picked) {
			const avgAge = await avgAgeOf(row.ss);
			if (avgAge !== undefined) {
				withAge.push({
					ss: row.ss,
					most: { avgAge, value: type === "old_champ" ? avgAge : -avgAge },
				});
			}
		}
		picked = withAge;
	}

	// (Points from its team stats rows, as a pro team's.)
	const points = await getAllSchoolPoints();
	const pointsOf = (ss: SchoolSeason) =>
		points.get(`${ss.season}-${sidOfTid(ss.tid)}`) ?? {
			gp: 0,
			pts: 0,
			oppPts: 0,
		};
	const mov = (ss: SchoolSeason) => {
		const { gp, pts, oppPts } = pointsOf(ss);
		return gp > 0 ? (pts - oppPts) / gp : 0;
	};
	picked = orderBy(
		picked,
		[(row) => row.most.value, (row) => mov(row.ss)],
		["desc", type === "best" || type === "best_non_playoff" ? "desc" : "asc"],
	).slice(0, LIMIT);

	const schools = await getSchools();
	const teamSeasons = picked.map(({ ss, most }, i) => {
		const s = schools.get(sidOfTid(ss.tid));
		return {
			tid: ss.tid,
			season: ss.season,
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			name: s?.name ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
			imgURLSmall: s?.imgURLSmall,
			won: ss.won,
			lost: ss.lost,
			tied: 0,
			otl: 0,
			winp: winp(ss),
			standingsPts: 0,
			ptsPct: 0,
			playoffRoundsWon: ss.playoffRoundsWon,
			seed: ss.seed ?? null,
			rank: i + 1,
			mov: mov(ss),
			gp: pointsOf(ss).gp,
			pts: pointsOf(ss).gp > 0 ? pointsOf(ss).pts / pointsOf(ss).gp : 0,
			oppPts: pointsOf(ss).gp > 0 ? pointsOf(ss).oppPts / pointsOf(ss).gp : 0,
			most,
			ovr: undefined,
		};
	});

	return {
		college: true,
		description: info.description,
		extraCols,
		teamSeasons,
		ties: false,
		otl: false,
		title: info.title,
		type,
		usePts: false,
	};
};

// Roster Continuity for schools, one conference at a time (365 columns
// wouldn't fit): each school's share of its minutes played by men who played
// for it the season before. Its current conference's schools.
export const collegeRosterContinuity = async (cidInput: number | undefined) => {
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const schools = await getSchools();
	const userSid = g.get("userSid");
	const cid =
		cidInput !== undefined && confs.some((conf) => conf.cid === cidInput)
			? cidInput
			: ((userSid !== undefined ? schools.get(userSid)?.cid : undefined) ??
				confs[0]?.cid ??
				0);
	const confSchools = orderBy(
		[...schools.values()].filter((s) => s.cid === cid),
		(s) => s.abbrev,
	);

	// Minutes by pid, for each of the conference's schools, a season at a time.
	const minutesOf = async (season: number) => {
		const out = new Map<number, Map<number, number>>(
			confSchools.map((s) => [s.sid, new Map()]),
		);
		for (const row of await seasonStatRows(season)) {
			const bySid = out.get(row.sid);
			if (bySid) {
				bySid.set(row.pid, row.min);
			}
		}
		return out;
	};

	const seasons: (number | undefined)[][] = [];
	let prev: Map<number, Map<number, number>> | undefined;
	for (let season = firstCollegeSeason(); season <= g.get("season"); season++) {
		const minutes = await minutesOf(season);
		if (prev) {
			const prevMinutes = prev;
			seasons.push(
				confSchools.map((s) => {
					let sum = 0;
					let kept = 0;
					for (const [pid, min] of minutes.get(s.sid)!) {
						sum += min;
						if (prevMinutes.get(s.sid)!.has(pid)) {
							kept += min;
						}
					}
					if (prevMinutes.get(s.sid)!.size === 0) {
						// (Not in the league the season before.)
						return undefined;
					}
					// (No games yet this season.)
					return sum === 0 ? 1 : kept / sum;
				}),
			);
		}
		prev = minutes;
	}
	seasons.reverse();

	return {
		college: true,
		abbrevs: confSchools.map((s) => s.abbrev),
		seasons,
		userAbbrev:
			userSid !== undefined ? (schools.get(userSid)?.abbrev ?? "") : "",
		cid,
		confs: confs.map((conf) => ({ cid: conf.cid, name: conf.name })),
	};
};
