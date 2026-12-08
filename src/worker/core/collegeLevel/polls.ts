import {
	getCollegeGamesOnDay,
	getSchoolSeasons,
	putSchoolSeason,
	schoolPointsNow,
	schoolSeasonsNow,
} from "./read.ts";
import {
	isCommittedHighSchooler,
	isSchoolTid,
	sameRegion,
	sidOfTid,
} from "../../../common/college.ts";
import type {
	PollVoter,
	School,
	SchoolPollBallots,
	SchoolPolls,
} from "../../../common/collegeTypes.ts";
import { makeSeededRandom, realGauss } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import { userSchoolTids } from "./shownSchool.ts";
import { league, player, team } from "../index.ts";
import { collegeCalendar } from "./calendar.ts";
import { collegeLevelPlayers } from "./players.ts";

// THE TOP 25, a media poll voted like the real one
//
// A panel of about 60 made-up writers and broadcasters, each in a college
// town, ranks 25 schools a week: 25 points for a first-place vote down to 1
// for 25th, the points added up, ties sharing a rank, everyone else with a
// vote "receiving votes". A preseason poll when the season starts, one each
// Monday for the week to Sunday from the opener on, the last of the season
// after Selection Sunday, and the final one after the title game. Every
// ballot is kept (and shown) like the real poll's.
//
// pollScores is what the whole panel sees: records and the conference a
// team plays in more than a power rating would, early on still the
// preseason's rosters. Each voter reads it his own way, with the leanings
// studies of real ballots find (teams from his state, program names, the
// big conferences), starts from last week's ballot, and moves teams on this
// week's results: a loss drops a team, more so to a team he doesn't rank.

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
export const rosterStrength = async () => {
	const rosters = new Map<number, any[]>();
	for (const p of await collegeLevelPlayers()) {
		// (Not a high schooler committed to a school when college arrived,
		// till he enrolls.)
		if (!p.school || isCommittedHighSchooler(p)) {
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

// Ballots in a poll and voters on the panel, as the real poll's (61 ballots
// in 2025-26's preseason poll, 57 in its final one).
const PANEL_SIZE = 62;
// A voter misses a week now and then.
const MISS_ODDS = 0.03;
// Voters replaced each season.
const TURNOVER = 0.08;
// The most voters from one state and one town.
const MAX_PER_STATE = 3;

const MEDIA: [PollVoter["medium"], number][] = [
	["Newspaper", 0.5],
	["Website", 0.25],
	["Radio", 0.1],
	["TV", 0.1],
	["Podcast", 0.05],
];

// Where writers cover college basketball: towns of schools in the big
// conferences most.
const TOWN_WEIGHT = { 1: 4, 2: 2, 3: 1, 4: 0.5 } as const;

const pickWeighted = <T>(items: [T, number][]) => {
	const total = items.reduce((sum, [, w]) => sum + w, 0);
	let r = Math.random() * total;
	for (const [item, w] of items) {
		r -= w;
		if (r <= 0) {
			return item;
		}
	}
	return items.at(-1)![0];
};

const uniformIn = (a: number, b: number) => a + Math.random() * (b - a);

const newVoters = async (
	n: number,
	schools: School[],
	taken: PollVoter[],
	season: number,
) => {
	const tierByCid = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.tier]),
	);
	const perState = new Map<string, number>();
	const towns = new Set<string>();
	for (const v of taken) {
		perState.set(v.state, (perState.get(v.state) ?? 0) + 1);
		towns.add(`${v.town}|${v.state}`);
	}
	let vid = Math.max(-1, ...taken.map((v) => v.vid)) + 1;
	const voters: PollVoter[] = [];
	for (let i = 0; i < n; i++) {
		const open = schools.filter(
			(s) =>
				s.state &&
				(perState.get(s.state) ?? 0) < MAX_PER_STATE &&
				!towns.has(`${s.region}|${s.state}`),
		);
		const s = pickWeighted(
			(open.length > 0 ? open : schools).map((s) => [
				s,
				TOWN_WEIGHT[tierByCid.get(s.cid) ?? 3] *
					// One more voter in a state counts for less.
					0.5 ** (perState.get(s.state) ?? 0),
			]),
		);
		perState.set(s.state, (perState.get(s.state) ?? 0) + 1);
		towns.add(`${s.region}|${s.state}`);
		const { firstName, lastName } = await player.name("USA");
		voters.push({
			vid: vid++,
			name: `${firstName} ${lastName}`,
			medium: pickWeighted(MEDIA),
			town: s.region,
			state: s.state,
			since: season,
			noise: uniformIn(0.12, 0.38),
			brand: uniformIn(0, 0.45),
			power: uniformIn(0, 0.35),
			home: uniformIn(0.1, 0.6),
			stick: uniformIn(0.5, 1.1),
			recency: uniformIn(0.7, 1.3),
		});
	}
	return voters;
};

// This season's panel: last season's, a few replaced.
const panelFor = async (season: number) => {
	const panel = g.get("schoolPollVoters");
	if (panel?.season === season) {
		return panel.voters;
	}
	const kept = (panel?.voters ?? []).filter(() => Math.random() > TURNOVER);
	const voters = [
		...kept,
		...(await newVoters(
			PANEL_SIZE - kept.length,
			await idb.cache.schools.getAll(),
			kept,
			season,
		)),
	];
	await league.setGameAttributes({
		schoolPollVoters: { season, voters },
	});
	return voters;
};

// How a voter sees one team, all season, apart from the results (the same
// each week): his own read of it, in standard deviations.
const tasteOf = (vid: number, sid: number, season: number) =>
	realGauss(
		0,
		1,
		makeSeededRandom(
			(Math.imul(vid + 1, 2654435761) ^
				Math.imul(sid + 1, 40503) ^
				Math.imul(season, 97)) |
				0,
		),
	);

type WeekResult = { opp: number; won: boolean; home: boolean; road: boolean };

// Each school's games from the day after the last poll through this one.
const resultsSince = async (season: number, from: number, to: number) => {
	const results = new Map<number, WeekResult[]>();
	for (let day = from; day <= to; day++) {
		for (const game of await getCollegeGamesOnDay(season, day)) {
			const [t0, t1] = game.teams;
			if (!isSchoolTid(t0.tid) || !isSchoolTid(t1.tid) || t0.pts === t1.pts) {
				continue;
			}
			const neutral = !!(game as { neutralSite?: boolean }).neutralSite;
			for (const [i, side] of [t0, t1].entries()) {
				const opp = i === 0 ? t1 : t0;
				const sid = sidOfTid(side.tid);
				const list = results.get(sid) ?? [];
				list.push({
					opp: sidOfTid(opp.tid),
					won: side.pts > opp.pts,
					home: i === 0 && !neutral,
					road: i === 1 && !neutral,
				});
				results.set(sid, list);
			}
		}
	}
	return results;
};

// What this week's games do to a team on one voter's ballot: a win over a
// team he ranks lifts it (more on the road, more the better that team), a
// loss drops it, much more to a team he doesn't rank or at home.
const shockOf = (results: WeekResult[], prevRanks: Map<number, number>) => {
	let shock = 0;
	for (const r of results) {
		const oppRank = prevRanks.get(r.opp);
		if (r.won) {
			shock +=
				oppRank === undefined
					? 0.03
					: 0.18 + (r.road ? 0.08 : 0) + (0.14 * (26 - oppRank)) / 25;
		} else {
			shock -=
				oppRank === undefined
					? 0.45 + (r.home ? 0.12 : 0)
					: 0.24 - (r.road ? 0.07 : 0) - (0.1 * (26 - oppRank)) / 25;
		}
	}
	return shock;
};

const ballotOf = ({
	voter,
	sids,
	scores,
	season,
	prestigeZ,
	tierBySid,
	stateBySid,
	prevRanks,
	results,
	lastYear,
	finalBoost,
}: {
	voter: PollVoter;
	sids: number[];
	scores: Map<number, number>;
	season: number;
	prestigeZ: Map<number, number>;
	tierBySid: Map<number, number>;
	stateBySid: Map<number, string>;
	prevRanks: Map<number, number> | undefined;
	results: Map<number, WeekResult[]>;
	lastYear: Map<number, number>;
	finalBoost: Map<number, number>;
}) => {
	const opinions: [number, number][] = [];
	for (const sid of sids) {
		const tier = tierBySid.get(sid) ?? 3;
		const state = stateBySid.get(sid) ?? "";
		let x =
			scores.get(sid)! +
			voter.brand * prestigeZ.get(sid)! +
			voter.power * (tier === 1 ? 1 : tier === 2 ? 0.35 : 0) +
			voter.home *
				(state === voter.state
					? 1
					: state && sameRegion(state, voter.state)
						? 0.35
						: 0) +
			voter.noise * tasteOf(voter.vid, sid, season) +
			// This week's mood.
			0.3 * voter.noise * realGauss(0, 1);
		if (prevRanks) {
			// Last week's ballot holds, the top of it most: a team stays on it
			// unless something knocks it off.
			const prev = prevRanks.get(sid);
			if (prev !== undefined) {
				x += voter.stick * (0.15 + (0.65 * (26 - prev)) / 25);
			}
			const week = results.get(sid);
			if (week) {
				x += voter.recency * shockOf(week, prevRanks);
			}
		} else {
			// The preseason poll remembers last season's final one.
			const rank = lastYear.get(sid);
			if (rank !== undefined) {
				x += (0.5 * (26 - rank)) / 25;
			}
		}
		x += finalBoost.get(sid) ?? 0;
		opinions.push([sid, x]);
	}
	opinions.sort((a, b) => b[1] - a[1]);
	return opinions.slice(0, POLL_SIZE).map(([sid]) => sid);
};

// The poll from its ballots: points, first-place votes, shared ranks, the
// top 25 (more with a tie for 25th) and everyone else receiving votes.
export const tallyBallots = (ballots: number[][]) => {
	const points = new Map<number, number>();
	const firsts = new Map<number, number>();
	for (const ballot of ballots) {
		for (const [i, sid] of ballot.entries()) {
			points.set(sid, (points.get(sid) ?? 0) + POLL_SIZE - i);
		}
		if (ballot[0] !== undefined) {
			firsts.set(ballot[0], (firsts.get(ballot[0]) ?? 0) + 1);
		}
	}
	// Most points first; tied, the one with more first-place votes is listed
	// first, as the real poll does.
	const order = [...points].sort(
		(a, b) =>
			b[1] - a[1] ||
			(firsts.get(b[0]) ?? 0) - (firsts.get(a[0]) ?? 0) ||
			a[0] - b[0],
	);
	const sids: number[] = [];
	const ranks: number[] = [];
	const pts: number[] = [];
	const firstPlace: number[] = [];
	const others: [number, number][] = [];
	for (const [i, [sid, p]] of order.entries()) {
		const rank =
			i > 0 && order[i - 1]![1] === p ? ranks.at(-1)! : sids.length + 1;
		if (sids.length === i && rank <= POLL_SIZE) {
			sids.push(sid);
			ranks.push(rank);
			pts.push(p);
			firstPlace.push(firsts.get(sid) ?? 0);
		} else {
			others.push([sid, p]);
		}
	}
	return { sids, ranks, points: pts, firstPlace, others };
};

const publish = async (day: number, final?: boolean, champion?: number) => {
	const season = g.get("season");
	const scores = await pollScores(season);
	const schools = await idb.cache.schools.getAll();
	const tierByCid = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.tier]),
	);
	const tierBySid = new Map(
		schools.map((s) => [s.sid, tierByCid.get(s.cid) ?? 3]),
	);
	const stateBySid = new Map(schools.map((s) => [s.sid, s.state]));
	const prestigeMean =
		schools.reduce((sum, s) => sum + s.prestige, 0) /
		Math.max(1, schools.length);
	const prestigeZ = new Map(
		schools.map((s) => [s.sid, (s.prestige - prestigeMean) / 20]),
	);
	const sids = schools.map((s) => s.sid).filter((sid) => scores.has(sid));

	const prev = g.get("schoolPolls");
	const weeks = prev?.season === season ? [...prev.weeks] : [];
	const prevBallots = g.get("schoolPollBallots");
	const ballotWeeks =
		prevBallots?.season === season && prevBallots.weeks.length === weeks.length
			? [...prevBallots.weeks]
			: // (A save from before ballots: its weeks kept, with none.)
				weeks.map(() => ({ vids: [], ballots: [] }));
	const lastWeek = ballotWeeks.at(-1);
	const prevByVoter = new Map<number, Map<number, number>>();
	if (lastWeek) {
		for (const [i, vid] of lastWeek.vids.entries()) {
			prevByVoter.set(
				vid,
				new Map(lastWeek.ballots[i]!.map((sid, j) => [sid, j + 1])),
			);
		}
	}
	// A voter who missed last week (or new) starts from the poll itself.
	const lastPoll = weeks.at(-1);
	const pollRanks = lastPoll
		? new Map(lastPoll.sids.map((sid, i) => [sid, i + 1]))
		: undefined;

	const results =
		weeks.length > 0
			? await resultsSince(season, weeks.at(-1)!.day + 1, day)
			: new Map<number, WeekResult[]>();
	const lastYear = new Map<number, number>();
	if (weeks.length === 0) {
		for (const ss of await getSchoolSeasons(season - 1)) {
			if (ss.rank !== undefined) {
				lastYear.set(sidOfTid(ss.tid), ss.rank);
			}
		}
	}

	// The final poll, after the title game, goes by the national
	// tournament: the champion first on nearly every ballot, then how far
	// each team went.
	const finalBoost = new Map<number, number>();
	if (final) {
		for (const ss of await schoolSeasonsNow(season)) {
			const won = ss.playoffRoundsWon ?? -1;
			if (won > 0) {
				finalBoost.set(
					sidOfTid(ss.tid),
					0.25 * won + (sidOfTid(ss.tid) === champion ? 1.6 : 0),
				);
			}
		}
	}

	const vids: number[] = [];
	const ballots: number[][] = [];
	for (const voter of await panelFor(season)) {
		if (Math.random() < MISS_ODDS) {
			continue;
		}
		vids.push(voter.vid);
		ballots.push(
			ballotOf({
				voter,
				sids,
				scores,
				season,
				prestigeZ,
				tierBySid,
				stateBySid,
				prevRanks: prevByVoter.get(voter.vid) ?? pollRanks,
				results,
				lastYear,
				finalBoost,
			}),
		);
	}

	const tally = tallyBallots(ballots);
	const records = new Map(
		(await schoolSeasonsNow(season)).map((ss) => [sidOfTid(ss.tid), ss]),
	);
	weeks.push({
		day,
		...tally,
		won: tally.sids.map((sid) => records.get(sid)?.won ?? 0),
		lost: tally.sids.map((sid) => records.get(sid)?.lost ?? 0),
		voters: ballots.length,
		...(final ? { final: true as const } : {}),
	});
	ballotWeeks.push({ vids, ballots });
	const polls: SchoolPolls = { season, weeks };
	const allBallots: SchoolPollBallots = { season, weeks: ballotWeeks };
	await league.setGameAttributes({
		schoolPolls: polls,
		schoolPollBallots: allBallots,
	});

	// Each school's latest rank, on its season row.
	const rankBySid = new Map(tally.sids.map((sid, i) => [sid, tally.ranks[i]!]));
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

	// Your school's move in the poll pops up, as your team's news does.
	for (const tid of userSchoolTids()) {
		const sid = sidOfTid(tid);
		const lastIndex = lastPoll?.sids.indexOf(sid) ?? -1;
		const text = pollMoveText(
			sid,
			lastIndex >= 0
				? (lastPoll!.ranks?.[lastIndex] ?? lastIndex + 1)
				: undefined,
			rankBySid.get(sid),
			weeks.length === 0,
		);
		if (text) {
			logEvent({
				type: "info",
				text,
				showNotification: true,
				saveToDb: false,
				level: "college",
			});
		}
	}
};

// "The Duke Blue Devils moved up to No. 8 in the Top 25 (from No. 12)."
// Nothing when it didn't move.
const pollMoveText = (
	sid: number,
	before: number | undefined,
	after: number | undefined,
	preseason: boolean,
) => {
	const s = g.get("schoolInfoCache")[sid];
	if (!s || before === after) {
		return;
	}
	const top25 = `<a href="${helpers.leagueUrl(["top_25"])}">Top 25</a>`;
	const name = `The ${s.region} ${s.name}`;
	if (after === undefined) {
		return `${name} fell out of the ${top25} (they were No. ${before}).`;
	}
	if (preseason || before === undefined) {
		return `${name} are No. ${after} in the ${preseason ? "preseason " : ""}${top25}.`;
	}
	return `${name} moved ${after < before ? "up" : "down"} to No. ${after} in the ${top25} (from No. ${before}).`;
};

// When the season's school rows are made.
export const preseasonPoll = async () => {
	await publish(0);
};

// After the college calendar moves on: a poll for every week finished since
// the last one (just one, as of the latest results). Weeks are Monday to
// Sunday from opening night, a poll each Sunday night, the last of them
// after Selection Sunday; none during the national tournament.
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
	const calendar = collegeCalendar(g.get("season"));
	const lastDay = polls.weeks.at(-1)?.day ?? 0;
	const weekZero = calendar.opener - 1;
	const nextDay = Math.max(lastDay, weekZero) + DAYS_PER_WEEK;
	if (collegeDay < nextDay || nextDay > calendar.selectionSunday) {
		return;
	}
	const weeksDone = Math.floor((collegeDay - weekZero) / DAYS_PER_WEEK);
	await publish(
		Math.min(weekZero + weeksDone * DAYS_PER_WEEK, calendar.selectionSunday),
	);
};

// After the national title game (or the regular season, with no
// tournament).
export const finalPoll = async (collegeDay: number, champion?: number) => {
	const polls = g.get("schoolPolls");
	if (polls?.season === g.get("season") && polls.weeks.at(-1)?.final) {
		return;
	}
	await publish(collegeDay, true, champion);
};
