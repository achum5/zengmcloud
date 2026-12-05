import { putSchoolSeason, schoolPointsNow, schoolSeasonsNow } from "./read.ts";
import { sidOfTid } from "../../../common/college.ts";
import type { SchoolPolls } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league, team } from "../index.ts";
import { collegeCalendar } from "./calendar.ts";
import { collegeLevelPlayers } from "./players.ts";

// THE TOP 25
//
// A preseason poll from rosters and reputation when the season starts, then
// one a week from the opener on, and a final one when the regular season is
// over. Like real voters, the poll leans on records and the conference a
// team plays in more than a power rating would, and early on it still
// remembers the preseason.

const POLL_SIZE = 25;
const DAYS_PER_WEEK = 7;

// Strength of schedule, roughly, in standard deviations: power conference
// teams get credit for the teams they play.
const TIER_BONUS = { 1: 0.6, 2: 0.3, 3: 0, 4: -0.4 } as const;

const zScores = (values: Map<number, number>) => {
	const xs = [...values.values()];
	const n = Math.max(1, xs.length);
	const mean = xs.reduce((a, b) => a + b, 0) / n;
	const sd = Math.sqrt(xs.reduce((a, b) => a + (b - mean) ** 2, 0) / n) || 1;
	return new Map([...values].map(([sid, x]) => [sid, (x - mean) / sd]));
};

// How good each roster looks (team ovr of its healthy players), by sid.
const rosterStrength = async () => {
	const rosters = new Map<number, any[]>();
	for (const p of await collegeLevelPlayers()) {
		if (!p.school) {
			continue;
		}
		const r = p.ratings.at(-1)!;
		const list = rosters.get(p.school.sid) ?? [];
		list.push({
			pid: p.pid,
			injury: p.injury,
			value: p.value,
			ratings: { ovr: r.ovr, ovrs: r.ovrs, pos: r.pos },
		});
		rosters.set(p.school.sid, list);
	}
	const strength = new Map<number, number>();
	for (const [sid, players] of rosters) {
		strength.set(
			sid,
			team.ovr(
				players.filter((p) => p.injury.gamesRemaining === 0),
				{},
			),
		);
	}
	return strength;
};

// In standard deviations: making the field, then each round won (a
// champion is clear of everyone).
const tourneyCredit = (roundsWon: number) =>
	roundsWon < 0 ? 0 : 0.3 + 0.35 * roundsWon;

export const pollScores = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const tierByCid = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.tier]),
	);
	const roster = zScores(await rosterStrength());
	const seasons = new Map(
		(await schoolSeasonsNow(season)).map((ss) => [sidOfTid(ss.tid), ss]),
	);
	const points = await schoolPointsNow(season);

	const winPct = new Map<number, number>();
	const margin = new Map<number, number>();
	let gpSum = 0;
	for (const s of schools) {
		const ss = seasons.get(s.sid);
		const gp = ss ? ss.won + ss.lost : 0;
		const pts = points.get(s.sid);
		gpSum += gp;
		// Two wins and two losses added, so a 3-0 start isn't a perfect record.
		winPct.set(s.sid, ((ss?.won ?? 0) + 2) / (gp + 4));
		margin.set(s.sid, pts && pts.gp > 0 ? (pts.pts - pts.oppPts) / pts.gp : 0);
	}
	const gp = gpSum / Math.max(1, schools.length);
	const winZ = zScores(winPct);
	const marginZ = zScores(margin);

	// The roster's say fades as games are played, but voters never quite let
	// go of what they thought in November.
	const rosterWeight = gp === 0 ? 1 : Math.max(0.35, 1.2 - gp / 15);
	const resultsWeight = Math.min(1, gp / 6);

	const scores = new Map<number, number>();
	for (const s of schools) {
		const tier = tierByCid.get(s.cid) ?? 3;
		scores.set(
			s.sid,
			rosterWeight * (roster.get(s.sid) ?? -2) +
				resultsWeight *
					(1.2 * winZ.get(s.sid)! +
						0.7 * marginZ.get(s.sid)! +
						TIER_BONUS[tier]) +
				// Reputation, a little.
				s.prestige / 100 +
				// The national tournament, which the final poll follows.
				tourneyCredit(seasons.get(s.sid)?.playoffRoundsWon ?? -1),
		);
	}
	return scores;
};

const publish = async (day: number, final?: boolean) => {
	const season = g.get("season");
	const scores = await pollScores(season);
	const sids = [...scores]
		.sort((a, b) => b[1] - a[1])
		.slice(0, POLL_SIZE)
		.map(([sid]) => sid);

	const prev = g.get("schoolPolls");
	const weeks = prev?.season === season ? [...prev.weeks] : [];
	weeks.push(final ? { day, sids, final: true } : { day, sids });
	const polls: SchoolPolls = { season, weeks };
	await league.setGameAttributes({ schoolPolls: polls });

	// Each school's latest rank, on its season row.
	const rankBySid = new Map(sids.map((sid, i) => [sid, i + 1]));
	for (const ss of await schoolSeasonsNow(season)) {
		const rank = rankBySid.get(sidOfTid(ss.tid));
		if (rank !== ss.rank) {
			if (rank === undefined) {
				delete ss.rank;
			} else {
				ss.rank = rank;
			}
			await putSchoolSeason(ss);
		}
	}
};

// When the season's school rows are made.
export const preseasonPoll = async () => {
	await publish(0);
};

// After the college calendar moves on: a poll for every week finished since
// the last one (just one, as of the latest results).
export const pollTick = async (collegeDay: number) => {
	const polls = g.get("schoolPolls");
	if (polls?.season !== g.get("season")) {
		// Switched on mid-season, before polls existed.
		await publish(collegeDay);
		return;
	}
	if (polls.weeks.at(-1)?.final) {
		return;
	}
	const lastDay = polls.weeks.at(-1)?.day ?? 0;
	// Weeks Monday to Sunday from opening night, a poll each Sunday night.
	const COLLEGE_OPENER_DAY = collegeCalendar(g.get("season")).opener;
	const nextDay = Math.max(lastDay, COLLEGE_OPENER_DAY - 1) + DAYS_PER_WEEK;
	if (collegeDay < nextDay) {
		return;
	}
	const weeksDone = Math.floor(
		(collegeDay - (COLLEGE_OPENER_DAY - 1)) / DAYS_PER_WEEK,
	);
	await publish(COLLEGE_OPENER_DAY - 1 + weeksDone * DAYS_PER_WEEK);
};

// After the national title game (or the regular season, with no
// tournament).
export const finalPoll = async (collegeDay: number) => {
	const polls = g.get("schoolPolls");
	if (polls?.season === g.get("season") && polls.weeks.at(-1)?.final) {
		return;
	}
	await publish(collegeDay, true);
};
