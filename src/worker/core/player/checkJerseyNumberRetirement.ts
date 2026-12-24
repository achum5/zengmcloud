import { bySport } from "../../../common/sportFunctions.ts";
import type { Player, Team } from "../../../common/types.ts";
import { maxBy, orderBy } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g, logEvent, helpers } from "../../util/index.ts";
import { getThreshold } from "./madeHof.football.ts";
import { userControlsTeam } from "../../util/userControlsTeam.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { checkSchoolJerseyRetirement } from "../collegeLevel/retiredJerseys.ts";

// Higher in basketball, because real player leagues have a lot
export const MAX_RETIRED_JERSEY_NUMBERS_PER_AI_TEAM =
	__SPORT === "basketball" ? 30 : 12;

// Just the stats used here, so this works with a row from p.stats or a processed stats row. Missing stats (like in historical data, or a custom league file) are treated as 0
export const getValueStatsRow = (
	ps: Partial<
		Record<
			| "war"
			| "dws"
			| "ows"
			| "ewa"
			| "av"
			| "evG"
			| "ppG"
			| "shG"
			| "evA"
			| "ppA"
			| "shA"
			| "ops"
			| "dps"
			| "gps",
			number
		>
	>,
) => {
	const value = bySport({
		baseball: ps.war ?? 0,
		basketball: ((ps.dws ?? 0) + (ps.ows ?? 0) + (ps.ewa ?? 0)) / 2,
		football: ps.av ?? 0,
		hockey: (() => {
			const g = (ps.evG ?? 0) + (ps.ppG ?? 0) + (ps.shG ?? 0);
			const a = (ps.evA ?? 0) + (ps.ppA ?? 0) + (ps.shA ?? 0);
			return (g + a) / 25 + (ps.ops ?? 0) + (ps.dps ?? 0) + 0.6 * (ps.gps ?? 0);
		})(),
	});

	if (Number.isNaN(value)) {
		// Could happen in a custom league file with missing stats
		return 0;
	}

	return value;
};

// Ideally p should be a Player object, but a processed player object works too if it's in the right format
export const getBestPos = (
	p: {
		ratings: {
			pos: string;
			season: number;
		}[];
		// tid is only needed if the tid parameter is defined. The rest are value stats for each sport
		stats: {
			season: number;
			tid?: number;
			war?: number;
			ewa?: number;
			av?: number;
			ps?: number;
			ops?: number;
			dps?: number;
			gps?: number;
		}[];
	},
	tid: number | undefined,
): string => {
	const posBySeason: Record<number, string> = {};

	for (const row of p.ratings) {
		if (row.pos !== undefined && row.season !== undefined) {
			posBySeason[row.season] = row.pos;
		}
	}

	const posByEWA: Record<string, number> = {};
	for (const ps of p.stats) {
		if (ps.tid === tid || tid === undefined) {
			const ewa =
				bySport({
					baseball: ps.war,
					basketball: ps.ewa,
					football: ps.av,

					// ps is only in processed stats rows, not in Player objects
					hockey: ps.ps ?? (ps.ops ?? 0) + (ps.dps ?? 0) + (ps.gps ?? 0),
				}) ?? 0;
			const pos = posBySeason[ps.season];
			if (pos !== undefined) {
				//console.log(ps.pos, ps)
				if (posByEWA[pos] === undefined) {
					posByEWA[pos] = ewa;
				} else {
					posByEWA[pos] += ewa;
				}
			}
		}
	}

	return (
		maxBy(Object.entries(posByEWA), ([, ewa]) => ewa)?.[0] ??
		p.ratings.at(-1)?.pos ??
		"?"
	);
};

// const posCounts = {};

// score over 1 means eligible to be retired by AI
export const getScore = (p: Player, tid: number) => {
	let value = 0;
	for (const ps of p.stats) {
		if (ps.tid === tid) {
			value += getValueStatsRow(ps);
		}
	}

	const threshold = bySport({
		baseball: 40,
		basketball: 80,
		football: (() => {
			const mostCommonPosition = getBestPos(p, tid);

			let threshold = getThreshold(mostCommonPosition);
			if (threshold > 80) {
				threshold = 80;
			}
			if (mostCommonPosition === "WR" || mostCommonPosition === "TE") {
				threshold -= 12;
			} else if (mostCommonPosition === "LB") {
				threshold -= 5;
			} else if (mostCommonPosition === "CB") {
				threshold += 4;
			}

			return threshold;
		})(),
		hockey: 80,
	});

	const score =
		value /
		(helpers.gameAndSeasonLengthScaleFactor() * g.get("hofFactor") * threshold);

	return score;
};

// (Also a school's, collegeLevel/retiredJerseys.ts: its own cap and news.)
export const retireJerseyNumber = async ({
	number,
	p,
	score,
	tid,
	max = MAX_RETIRED_JERSEY_NUMBERS_PER_AI_TEAM,
	text,
	showNotification = false,
	force = false,
}: {
	number: string;
	p: Player;
	score: number;
	tid: number;
	max?: number;
	text?: string;
	showNotification?: boolean;
	// Retired even when the team's list is full of better careers (a number
	// it pre-retired: it promised).
	force?: boolean;
}) => {
	const t = await idb.cache.teams.get(tid);
	if (!t) {
		return;
	}

	if (!t.retiredJerseyNumbers) {
		t.retiredJerseyNumbers = [];
	}

	// If too many retired jerseys, delete them until we have a free space
	while (t.retiredJerseyNumbers.length > max - 1) {
		const sorted: NonNullable<Team["retiredJerseyNumbers"]> = orderBy(
			t.retiredJerseyNumbers,
			"score",
			"asc",
		);
		const worstRetiredJersey = sorted[0]!;

		if (
			!force &&
			worstRetiredJersey.score !== undefined &&
			worstRetiredJersey.score > score
		) {
			return;
		}

		t.retiredJerseyNumbers = t.retiredJerseyNumbers.filter(
			(row) => row !== worstRetiredJersey,
		);
	}

	const seasonRetired = g.get("season");

	// Last season player played for team
	const seasonTeamInfo =
		p.stats.findLast((row) => row.tid === t.tid)?.season ?? seasonRetired;

	t.retiredJerseyNumbers.push({
		number,
		seasonRetired,
		seasonTeamInfo,
		pid: p.pid,
		text: "",
		score,
	});

	/*if (!posCounts[mostCommonPosition]) {
		posCounts[mostCommonPosition] = 0;
	}
	posCounts[mostCommonPosition]++;
	console.log(posCounts);*/

	await idb.cache.teams.put(t);

	await logEvent({
		type: "retiredJersey",
		text:
			text ??
			`The ${t.region} ${t.name} retired <a href="${helpers.leagueUrl([
				"player",
				p.pid,
			])}">${p.firstName} ${p.lastName}</a>'s #${number}.`,
		showNotification,
		pids: [p.pid],
		tids: [t.tid],
		score: 20,
	});
};

// The number he did the most in for the team (value of his seasons in it).
export const bestJerseyNumber = (p: Player, tid: number) => {
	const valuesByJerseyNumber = new Map<string, number>();
	for (const ps of p.stats) {
		if (ps.tid !== tid || ps.jerseyNumber === undefined) {
			continue;
		}
		const value = getValueStatsRow(ps);
		const prevValue = valuesByJerseyNumber.get(ps.jerseyNumber) ?? 0;
		valuesByJerseyNumber.set(ps.jerseyNumber, prevValue + value);
	}

	let number: string | undefined;
	let maxValue = -Infinity;
	for (const [jerseyNumber, value] of valuesByJerseyNumber) {
		if (value > maxValue) {
			maxValue = value;
			number = jerseyNumber;
		}
	}
	return number;
};

// Numbers pre-retired for him (preRetiredJerseyNumbers.ts) are retired now,
// by user and CPU teams alike, whatever the jersey retirement setting: the
// team promised.
const retirePreRetiredJerseyNumbers = async (p: Player) => {
	for (const t of await idb.cache.teams.getAll()) {
		const row = t.preRetiredJerseyNumbers?.find((row) => row.pid === p.pid);
		if (!row) {
			continue;
		}

		t.preRetiredJerseyNumbers = t.preRetiredJerseyNumbers!.filter(
			(row2) => row2 !== row,
		);
		if (t.preRetiredJerseyNumbers.length === 0) {
			delete t.preRetiredJerseyNumbers;
		}
		await idb.cache.teams.put(t);

		if (
			t.retiredJerseyNumbers?.some(
				(row2) => row2.pid === p.pid && row2.number === row.number,
			)
		) {
			continue;
		}

		const userTeam = userControlsTeam(t.tid);
		await retireJerseyNumber({
			number: row.number,
			p,
			score: getScore(p, t.tid),
			tid: t.tid,
			// A user team's list has no cap, as when it retires one itself.
			max: userTeam ? Infinity : MAX_RETIRED_JERSEY_NUMBERS_PER_AI_TEAM,
			showNotification: userTeam,
			force: true,
		});
	}
};

const checkJerseyNumberRetirement = async (p: Player) => {
	await retirePreRetiredJerseyNumbers(p);

	if (!g.get("aiJerseyRetirement")) {
		return;
	}

	// His schools' numbers by college rules (collegeLevel/retiredJerseys.ts).
	if (p.stats.some((ps) => isSchoolTid(ps.tid))) {
		await checkSchoolJerseyRetirement(p);
	}

	// Find team he played the most with
	const scoresByTid = new Map<number, number>();

	for (const ps of p.stats) {
		if (isSchoolTid(ps.tid)) {
			continue;
		}
		if (!scoresByTid.has(ps.tid)) {
			scoresByTid.set(ps.tid, getScore(p, ps.tid));
		}
	}

	if (scoresByTid.size === 0) {
		return;
	}

	for (const [tid, score] of scoresByTid) {
		if (score <= 1) {
			continue;
		}

		// Figure out most common jersey number
		const number = bestJerseyNumber(p, tid);
		if (number === undefined) {
			continue;
		}

		// Only for AI teams!
		if (userControlsTeam(tid)) {
			continue;
		}

		// Once per team (a number pre-retired for him, or one retired while he
		// still played).
		const t = await idb.cache.teams.get(tid);
		if (t?.retiredJerseyNumbers?.some((row) => row.pid === p.pid)) {
			continue;
		}

		await retireJerseyNumber({
			number,
			p,
			score,
			tid,
		});
	}
};

export default checkJerseyNumberRetirement;
