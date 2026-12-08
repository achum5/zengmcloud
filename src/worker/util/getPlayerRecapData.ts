import { onProSide } from "./proCollege.ts";
import {
	COLLEGE_HOF_AWARD,
	atLevel,
	collegeClassLabel,
	collegeStatsRows,
	isSchoolTid,
	schoolTid,
} from "../../common/college.ts";
import type {
	PlayerRecruitment,
	SchoolSeason,
} from "../../common/collegeTypes.ts";
import {
	schoolRoundsWonText,
	schoolSecondTourneyText,
} from "./schoolRoundsWon.ts";
import { getContractSummary } from "../core/contract/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "./index.ts";
import { getPlayoffsByConfBySeason } from "../views/frivolitiesTeamSeasons.ts";
import { getAwardCandidates } from "../core/awards/getAwardCandidates.ts";
import {
	DEFAULT_RECAP_MAX_PLAYERS,
	PHASE,
	PHASE_TEXT,
	RATINGS,
} from "../../common/constants.ts";
import { getGlobalSettings } from "./getGlobalSettings.ts";
import { hasSeasonNote } from "../../common/seasonNote.ts";

// What he's paid now (or asking for, as a free agent), as amount and exp.
// Undefined for a retired player.
const currentContractSummary = (p: any) => {
	const summary = getContractSummary(p);
	return summary ? { amount: summary.amount, exp: summary.exp } : undefined;
};
import { team } from "../core/index.ts";

// Data for the league-wide "Player Recaps" workflow: a short written recap of
// one season for EVERY player in the league, filed into each player's own note.
//
// The point is to humanize the league - a player whose note reads like a career
// rather than a stat line. So each player carries their whole history, not just
// the season being written: every season's stats AND full ratings, every
// transaction, awards, feats and injuries. The AI needs the arc to say anything
// true about the year.
//
// Delivered in BATCHES because that is far more than fits in one prompt. The
// batch size is a global setting (recapMaxPlayers).
//
// EVERYTHING IS TRUNCATED AT THE SEASON BEING WRITTEN. Backfilling an old year
// with the full record in hand produced recaps full of hindsight - "he'd hang on
// one more year in Vancouver", "by the time he collected a ring in 2002" - which
// reads as prophecy rather than a season recap. Rather than instructing the AI
// not to look ahead (which it will do anyway, because the data is right there),
// the future is simply absent: no later stats, ratings, awards, transactions,
// feats or injuries, and no present-day facts either - the team, contract,
// injury, retirement and Hall of Fame status a player has TODAY are all things
// that had not happened yet.

export type RecapPlayerSeasonStats = {
	season: number;
	age: number;
	abbrev: string;
	// How that team did that year ("45-37, lost in the first round"), so reading
	// a career top to bottom shows what he was playing FOR each season.
	teamResult?: string;
	playoffs: boolean;
	gp: number;
	gs?: number;
	min: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	per?: number;
	ewa?: number;
};

export type RecapPlayerSeasonRatings = {
	season: number;
	age: number;
	pos: string;
	ovr: number;
	pot: number;
	// Every sub-rating for the season, keyed by the sport's rating names.
	ratings: Record<string, number>;
};

export type RecapPlayer = {
	pid: number;
	name: string;
	pos: string;
	age: number;
	born: { year: number; loc: string };
	hgt: number;
	weight: number;
	draft: {
		year: number;
		round: number;
		pick: number;
		originalTid: number;
		abbrev?: string;
	};
	// Team(s) they actually played for THAT season, from that season's stat rows
	// - not p.tid, which is where they are today.
	teamAbbrevs: string[];
	// Only set when they had already retired / been inducted by then.
	retiredYear: number | undefined;
	hof: boolean;
	// Present-day facts, included ONLY when writing the current season.
	contract?: { amount: number; exp: number };
	injury?: { type: string; gamesRemaining: number };
	// Whole career, oldest first.
	stats: RecapPlayerSeasonStats[];
	ratings: RecapPlayerSeasonRatings[];
	// His best single game in each category this season - the concrete detail
	// that makes a recap read like writing instead of a summary. Each carries
	// the game it happened in, because whether two of them share a night is the
	// difference between a triple-double and three separate good games.
	seasonHighs?: Record<string, { value: number; gid?: number }>;
	// Where he finished in each award race this season, when he was in it at all.
	awardFinishes: { name: string; rank: number }[];
	awards: { season: number; type: string }[];
	transactions: string[];
	injuries: { season: number; type: string; games: number }[];
	feats: { season: number; text: string }[];
	// Only for the season's draft class: where they went and what they joined.
	draftInfo?: RecapDraftInfo;
	// His college career (the college level's), for the draft class he came
	// out in: everything he did in school, kept apart from his pro career.
	college?: RecapCollege;
	// This is the season they retired after, so the batch asks for a career
	// retrospective alongside the season recap. The whole career is already in
	// the block above; this is the summary a retrospective actually leans on.
	retiring?: RecapRetirement;
	// The season's storylines, worked out here so they are stated rather than
	// left for the AI to derive from rows of numbers: the jump or drop from last
	// season, a career high, his place on his own team and in the league, a
	// contract year, a new team. Deriving these is exactly where a model goes
	// wrong or doesn't bother, and they are what makes a recap read as a story.
	hooks: string[];
	// Whether this player's note already has a section for the season being
	// written, so the UI can report how much is already done.
	alreadyWritten: boolean;
};

// Who a player actually played WITH. Without this the AI can't say a word about
// a player's role - whether he was the first option, who he was deferring to,
// who went down and left him carrying it - which is most of what a season recap
// is about. Sent once per team for the whole batch rather than per player.
export type RecapTeamPlayer = {
	name: string;
	pos: string;
	age: number;
	gp: number;
	min: number;
	pts: number;
	trb: number;
	ast: number;
};

export type RecapLeagueTeam = {
	abbrev: string;
	// The full name that season, so the AI writes "the Toronto Raptors" rather
	// than guessing a city from an abbreviation - and so the name matches when
	// the note is turned into links.
	region?: string;
	name?: string;
	won: number;
	lost: number;
	result: string;
	conf?: string;
	// Top of the rotation by minutes, so a player's block has a supporting cast.
	roster: RecapTeamPlayer[];
};

// A teammate on the roster a rookie landed on, so the AI can talk about fit
// rather than guessing at it.
export type RecapRosterSpot = {
	name: string;
	pos: string;
	age: number;
	ovr: number;
	pot: number;
};

// What a career retrospective leans on: the totals, the span, where he spent
// it. Everything here is derivable from the season rows, but a retrospective
// that has to add up eighteen seasons itself gets them wrong.
export type RecapRetirement = {
	ageAtRetirement: number;
	seasonsPlayed: number;
	firstSeason?: number;
	lastSeason?: number;
	totalGP: number;
	peakOvr: number;
	// Per game across the whole career, regular season and playoffs.
	career?: Record<string, number>;
	playoffs?: Record<string, number>;
	// Every team he suited up for, with the span and games.
	teams: { abbrev: string; from: number; to: number; gp: number }[];
	rings: number;
	// His best single game in each category over the whole career, regular
	// season and playoffs apart: the nights a retrospective is told through,
	// which no amount of per-game averages gives a writer. Each carries the
	// season and team it came with, and the game, so bests from the same night
	// can be told as one.
	careerHighs?: Record<string, RecapCareerHigh>;
	playoffHighs?: Record<string, RecapCareerHigh>;
};
export type RecapCareerHigh = {
	value: number;
	season: number;
	abbrev: string;
	gid?: number;
};

export type RecapDraftInfo = {
	round: number;
	pick: number;
	overall?: number;
	abbrev: string;
	// The drafting team's season, and the roster the rookie is joining.
	teamResult?: string;
	roster: RecapRosterSpot[];
};

// HIS COLLEGE CAREER, for the draft class (Alex, 2026-12-08: the draft
// write-up has all of a prospect's college info). On a pro league running its
// college level a player's college lines are rows of his own stats with his
// school's tid (common/college.ts statsRowsAt), his college awards are on his
// own award list, and how he got there is on p.school. They are told apart
// from his pro career, which they used to be read into as if a school were a
// pro team.
export type RecapCollegeSeason = {
	season: number;
	age: number;
	// "FR" to "5TH".
	classYear: string;
	// The school by its full name that season, and its conference.
	school: string;
	abbrev: string;
	conf?: string;
	// "28-6, 15-3 in conference".
	record?: string;
	// How the school's year went, in order: its final Top 25 rank, the
	// conference tournament, an early-season event won, the national
	// tournament (seed and how far it went) or the Invitational.
	finish: string[];
	// His regular season and postseason lines at the school.
	stats?: RecapPlayerSeasonStats;
	postseason?: RecapPlayerSeasonStats;
	// NIL he was paid there that season, thousands.
	nil?: number;
};
export type RecapCollege = {
	// Recruiting stars out of high school, and whether he signed out of high
	// school through recruiting (as against a player the level started with).
	stars?: number;
	recruited: boolean;
	// His recruitment out of high school (p.recruitments): class rank, the
	// schools that offered and those he visited.
	rank?: number;
	offers?: string[];
	visits?: string[];
	seasons: RecapCollegeSeason[];
	// Per game over his college career, regular season and postseason.
	career?: Record<string, number>;
	postseason?: Record<string, number>;
	// "after 2026: transferred from Kentucky Wildcats to Duke Blue Devils".
	transfers: string[];
	awards: { season: number; type: string }[];
	feats: { season: number; text: string }[];
	// His best college game in each category.
	careerHighs?: Record<string, RecapCareerHigh>;
	// How his college career ended: "left after his junior season (2027) for
	// the 2027 draft".
	left?: string;
};

// Players go out in batches, so on its own a block gives the AI no way to know
// whether 24 a night led the league or was thirtieth. Without that it either
// avoids the strongest sentence available or guesses at it. Sent once for the
// batch.
export type RecapStatLeaders = {
	stat: string;
	label: string;
	// Per-game average across everyone who qualified, so the era reads right: 24
	// a night means something different in a league averaging 9.
	leagueAvg: number;
	players: { name: string; abbrev: string; value: number }[];
};

// BBGM doesn't keep ballots - the award formulas ARE the vote - so the order is
// reconstructed by running the same ranking the game used to pick the winner.
export type RecapAwardRace = {
	name: string;
	players: { name: string; abbrev: string }[];
};

export type RecapPlayerBatch = {
	season: number;
	// Which pass this batch belongs to, so the prompt builder knows whether it's
	// writing season recaps or the draft class.
	filter: RecapFilter;
	// The pass cannot run yet - a draft class before its draft. No batch is
	// offered, but the counts still come back so anything filed by mistake can
	// be removed.
	notYet?: boolean;
	// Standings + playoff results for the season being written.
	leagueTeams: RecapLeagueTeam[];
	champion?: string;
	leaders: RecapStatLeaders[];
	awardRaces: RecapAwardRace[];
	batchIndex: number;
	batchCount: number;
	batchSize: number;
	// Everyone this pass covers for the season, written or not. The BATCHES are
	// cut from whoever is still unwritten, so this is bigger than
	// batchCount * batchSize once the season is part-way done.
	totalPlayers: number;
	// How many of those already have this year written.
	alreadyWrittenTotal: number;
	players: RecapPlayer[];
};

const num = (x: unknown): number => (typeof x === "number" ? x : 0);

// Max stats are stored as [value, gid]. The gid rides along: whether two
// category bests happened on the same night is the difference between a
// triple-double and three separate good games.
const maxEntry = (x: unknown): { value: number; gid?: number } | undefined =>
	Array.isArray(x) && typeof x[0] === "number"
		? { value: x[0], gid: typeof x[1] === "number" ? x[1] : undefined }
		: undefined;

const LEADER_STATS = [
	{ stat: "pts", label: "points" },
	{ stat: "trb", label: "rebounds" },
	{ stat: "ast", label: "assists" },
	{ stat: "stl", label: "steals" },
	{ stat: "blk", label: "blocks" },
	{ stat: "tp", label: "three-pointers" },
	{ stat: "min", label: "minutes" },
] as const;

const LEADER_BOARD_SIZE = 5;

// The best single game a player had in each category this season. Kept to the
// categories anyone writes about - "dropped 51 in March" is the kind of detail
// that makes a recap read like writing, and it is nowhere in a season average.
const HIGH_STATS = ["pts", "trb", "ast", "stl", "blk", "tp"] as const;

// A career's best single game in each category, up to and including `season`.
export const careerHighsFor = (
	p: any,
	season: number,
	playoffs: boolean,
	abbrevFor: (row: any) => string,
): Record<string, RecapCareerHigh> | undefined => {
	const out: Record<string, RecapCareerHigh> = {};
	for (const row of p.stats ?? []) {
		if (row.season > season || !!row.playoffs !== playoffs) {
			continue;
		}
		for (const stat of HIGH_STATS) {
			const entry = maxEntry(row[`${stat}Max`]);
			// (A tie keeps the first time he did it.)
			if (entry !== undefined && entry.value > (out[stat]?.value ?? 0)) {
				out[stat] = {
					value: entry.value,
					season: row.season,
					abbrev: abbrevFor(row),
					...(entry.gid !== undefined ? { gid: entry.gid } : {}),
				};
			}
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

const seasonHighsFor = (p: any, season: number) => {
	const out: Record<string, { value: number; gid?: number }> = {};
	for (const row of p.stats ?? []) {
		if (row.season !== season || row.playoffs) {
			continue;
		}
		for (const stat of HIGH_STATS) {
			const entry = maxEntry(row[`${stat}Max`]);
			// A player traded mid-season has a row per team, so take the better.
			if (entry !== undefined && entry.value > (out[stat]?.value ?? -1)) {
				out[stat] = entry;
			}
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

// A player has to have played a real share of the year to lead it. Taken from
// the longest season anyone actually played rather than from the numGames
// setting, so it works for a season in progress and for any league length.
const QUALIFY_SHARE = 0.4;

// Every player's combined regular-season line for one season. Combined, because
// a player traded in February has a row per team and neither one is his year.
const seasonTotalsByPid = (
	playersAll: any[],
	season: number,
	abbrevFor: (row: any) => string,
) => {
	const out = new Map<
		number,
		{ name: string; abbrev: string; gp: number; totals: Record<string, number> }
	>();
	for (const p of playersAll) {
		let entry:
			| {
					name: string;
					abbrev: string;
					gp: number;
					totals: Record<string, number>;
			  }
			| undefined;
		for (const row of p.stats ?? []) {
			if (row.season !== season || row.playoffs || num(row.gp) <= 0) {
				continue;
			}
			if (!entry) {
				entry = {
					name: `${p.firstName} ${p.lastName}`,
					abbrev: abbrevFor(row),
					gp: 0,
					totals: {},
				};
			}
			entry.gp += num(row.gp);
			for (const { stat } of LEADER_STATS) {
				const value =
					stat === "trb"
						? num(row.trb) || num(row.orb) + num(row.drb)
						: num(row[stat]);
				entry.totals[stat] = (entry.totals[stat] ?? 0) + value;
			}
			// Whoever he finished the year with is the team to name him under.
			entry.abbrev = abbrevFor(row);
		}
		if (entry) {
			out.set(p.pid, entry);
		}
	}
	return out;
};

const buildLeaders = (
	totalsByPid: Map<
		number,
		{ name: string; abbrev: string; gp: number; totals: Record<string, number> }
	>,
): RecapStatLeaders[] => {
	const rows = [...totalsByPid.values()];
	if (rows.length === 0) {
		return [];
	}
	const maxGp = rows.reduce((max, row) => Math.max(max, row.gp), 0);
	const minGp = Math.max(1, Math.round(maxGp * QUALIFY_SHARE));
	const qualified = rows.filter((row) => row.gp >= minGp);
	if (qualified.length === 0) {
		return [];
	}

	return LEADER_STATS.map(({ stat, label }) => {
		const perGame = qualified.map((row) => ({
			name: row.name,
			abbrev: row.abbrev,
			value: Math.round(((row.totals[stat] ?? 0) / row.gp) * 10) / 10,
		}));
		const leagueAvg =
			Math.round(
				(perGame.reduce((sum, row) => sum + row.value, 0) / perGame.length) *
					10,
			) / 10;
		return {
			stat,
			label,
			leagueAvg,
			players: perGame
				.sort((a, b) => b.value - a.value)
				.slice(0, LEADER_BOARD_SIZE),
		};
	});
};

// Top-twenty league ranks per game, among qualified players, in the categories
// a writer quotes. The leader boards stop at five, and "8th in the league in
// rebounding" is a sentence a recap otherwise can't write.
const RANK_DEPTH = 20;
const leagueRanks = (
	totalsByPid: Map<
		number,
		{ name: string; abbrev: string; gp: number; totals: Record<string, number> }
	>,
): Map<number, string[]> => {
	const rows = [...totalsByPid.entries()];
	const maxGp = rows.reduce((max, [, row]) => Math.max(max, row.gp), 0);
	const minGp = Math.max(1, Math.round(maxGp * QUALIFY_SHARE));
	const qualified = rows.filter(([, row]) => row.gp >= minGp);
	const out = new Map<number, string[]>();
	for (const { stat, label } of LEADER_STATS) {
		if (stat === "min") {
			continue;
		}
		const sorted = qualified
			.map(([pid, row]) => ({ pid, value: (row.totals[stat] ?? 0) / row.gp }))
			.filter((x) => x.value > 0)
			.sort((a, b) => b.value - a.value);
		let rank = 0;
		let prev: number | undefined;
		for (const [i, x] of sorted.entries()) {
			if (i >= RANK_DEPTH) {
				break;
			}
			if (prev === undefined || x.value !== prev) {
				rank = i + 1;
				prev = x.value;
			}
			const list = out.get(x.pid) ?? [];
			list.push(
				`${ordinalOf(rank)} in ${label} (${Math.round(x.value * 10) / 10})`,
			);
			out.set(x.pid, list);
		}
	}
	return out;
};

const ordinalOf = (n: number) => {
	const rem100 = n % 100;
	if (rem100 >= 11 && rem100 <= 13) {
		return `${n}th`;
	}
	return `${n}${["th", "st", "nd", "rd"][n % 10] ?? "th"}`;
};

const round1 = (x: number) => Math.round(x * 10) / 10;

export const storyHooks = ({
	statRows,
	season,
	teamAbbrevs,
	teamRoster,
	name,
	leagueRanks,
	contractExp,
	draftYear,
}: {
	statRows: RecapPlayerSeasonStats[];
	season: number;
	teamAbbrevs: string[];
	teamRoster: (abbrev: string) => RecapTeamPlayer[];
	name: string;
	leagueRanks: string[];
	contractExp?: number;
	draftYear?: number;
}): string[] => {
	const hooks: string[] = [];

	// A season can be split across teams, so sum the regular-season rows.
	const seasonLine = (yr: number) => {
		const rows = statRows.filter((row) => row.season === yr && !row.playoffs);
		const gp = rows.reduce((sum, row) => sum + row.gp, 0);
		if (gp === 0) {
			return undefined;
		}
		const total = (key: "pts" | "min" | "trb" | "ast") =>
			rows.reduce((sum, row) => sum + row[key], 0);
		const gs = rows.every((row) => row.gs !== undefined)
			? rows.reduce((sum, row) => sum + (row.gs ?? 0), 0)
			: undefined;
		return {
			gp,
			gs,
			pts: total("pts") / gp,
			min: total("min") / gp,
			trb: total("trb") / gp,
			ast: total("ast") / gp,
			abbrevs: rows.map((row) => row.abbrev),
		};
	};

	const now = seasonLine(season);
	if (!now) {
		return hooks;
	}
	const last = seasonLine(season - 1);

	if (last) {
		let change = `vs last season: ${round1(last.pts)} to ${round1(now.pts)} points and ${round1(last.min)} to ${round1(now.min)} minutes per game`;
		if (now.gs !== undefined && last.gs !== undefined) {
			change += `, ${last.gs} to ${now.gs} starts`;
		}
		hooks.push(change);

		const newTeam = teamAbbrevs.find(
			(abbrev) => !last.abbrevs.includes(abbrev),
		);
		if (newTeam) {
			hooks.push(`first season with ${newTeam}`);
		}
	} else if (!statRows.some((row) => row.season < season && !row.playoffs)) {
		// By draft year: in a league's first season nobody has earlier stats, and
		// every veteran would otherwise read as a rookie.
		if (draftYear === season - 1) {
			hooks.push("rookie season");
		}
	} else {
		const prev = statRows
			.filter((row) => row.season < season && !row.playoffs)
			.at(-1);
		if (prev) {
			hooks.push(`back in the league after not playing since ${prev.season}`);
		}
	}

	// Career highs, against at least two earlier seasons so a sophomore's every
	// number isn't a "career high".
	const earlier = [
		...new Set(
			statRows
				.filter((row) => row.season < season && !row.playoffs)
				.map((row) => row.season),
		),
	]
		.map((yr) => ({ yr, line: seasonLine(yr)! }))
		.filter((x) => x.line);
	if (earlier.length >= 2) {
		for (const [key, label] of [
			["pts", "points"],
			["trb", "rebounds"],
			["ast", "assists"],
		] as const) {
			const best = earlier.reduce((a, b) =>
				b.line[key] > a.line[key] ? b : a,
			);
			if (now[key] > best.line[key] && now[key] >= 3) {
				hooks.push(
					`career high in ${label} per game (previous best ${round1(best.line[key])} in ${best.yr})`,
				);
			}
		}
	}

	// Where he sat on his own team: the team he finished the year with.
	const abbrev = teamAbbrevs.at(-1);
	if (abbrev) {
		const roster = teamRoster(abbrev);
		const maxGp = roster.reduce((max, spot) => Math.max(max, spot.gp), 0);
		const regulars = roster.filter((spot) => spot.gp >= maxGp * 0.25);
		const me = regulars.find((spot) => spot.name === name);
		if (me) {
			const rank = (key: "pts" | "min") =>
				1 + regulars.filter((spot) => spot[key] > me[key]).length;
			const scoring = rank("pts");
			const minutes = rank("min");
			if (scoring <= 3) {
				hooks.push(
					scoring === 1
						? `led ${abbrev} in scoring`
						: `${ordinalOf(scoring)} on ${abbrev} in scoring`,
				);
			}
			if (minutes <= 3 && minutes !== scoring) {
				hooks.push(
					minutes === 1
						? `led ${abbrev} in minutes`
						: `${ordinalOf(minutes)} on ${abbrev} in minutes`,
				);
			}
		}
	}

	if (leagueRanks.length > 0) {
		hooks.push(`league: ${leagueRanks.join(", ")}`);
	}

	if (contractExp === season) {
		hooks.push("contract year: his deal runs out after this season");
	}

	return hooks;
};

// Career per-game totals for a retiring player (and a college career). The AI has every season row,
// but a retrospective that has to add up eighteen of them itself gets them
// wrong, so the sums are done here.
const PER_GAME = [
	"min",
	"pts",
	"trb",
	"ast",
	"stl",
	"blk",
	"tov",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
] as const;

export const careerLine = (rows: RecapPlayerSeasonStats[]) => {
	const gp = rows.reduce((sum, row) => sum + row.gp, 0);
	if (gp === 0) {
		return undefined;
	}
	const out: Record<string, number> = { gp };
	for (const key of PER_GAME) {
		const total = rows.reduce((sum, row) => sum + row[key], 0);
		out[key] = Math.round((total / gp) * 10) / 10;
	}
	out.fgp = out.fga! > 0 ? Math.round((out.fg! / out.fga!) * 1000) / 10 : 0;
	out.tpp = out.tpa! > 0 ? Math.round((out.tp! / out.tpa!) * 1000) / 10 : 0;
	out.ftp = out.fta! > 0 ? Math.round((out.ft! / out.fta!) * 1000) / 10 : 0;
	return out;
};

// A stats row as the prompt reads it.
const toRecapStats = (
	s: any,
	bornYear: number,
	abbrev: string,
	teamResult: string | undefined,
): RecapPlayerSeasonStats => ({
	season: s.season,
	age: s.season - bornYear,
	abbrev,
	teamResult,
	playoffs: !!s.playoffs,
	gp: num(s.gp),
	gs: s.gs,
	min: num(s.min),
	pts: num(s.pts),
	trb: num(s.trb) || num(s.orb) + num(s.drb),
	ast: num(s.ast),
	stl: num(s.stl),
	blk: num(s.blk),
	tov: num(s.tov),
	fg: num(s.fg),
	fga: num(s.fga),
	tp: num(s.tp),
	tpa: num(s.tpa),
	ft: num(s.ft),
	fta: num(s.fta),
	per: s.per,
	ewa: s.ewa,
});

const CLASS_WORDS: Record<string, string> = {
	FR: "freshman",
	SO: "sophomore",
	JR: "junior",
	SR: "senior",
	"5TH": "fifth-year senior",
};

// A college award on his own list (collegeLevel/awards.ts
// collegePlayerAwardAs): won in a season he played in school and not as a
// pro, or the College Hall of Fame.
export const isCollegeAward = (
	award: { season: number; type: string },
	collegeSeasons: Set<number>,
	proSeasons: Set<number>,
) =>
	award.type === COLLEGE_HOF_AWARD ||
	(collegeSeasons.has(award.season) && !proSeasons.has(award.season));

// What the college block needs to know about a school's season (its pro
// team season row, collegeTypes.ts SchoolSeason).
export type RecapSchoolSeason = Pick<
	SchoolSeason,
	| "won"
	| "lost"
	| "wonConf"
	| "lostConf"
	| "cid"
	| "region"
	| "name"
	| "abbrev"
	| "rank"
	| "seed"
	| "playoffRoundsWon"
	| "tourneyOpening"
	| "secondSeed"
	| "secondRoundsWon"
	| "confTourneyWon"
	| "eventWon"
>;

// How a school's season went, in words: final poll rank, conference
// tournament, an early-season event, then the national tournament or the
// Invitational. seasonOver: its postseason has been played.
export const schoolSeasonFinish = (
	ss: RecapSchoolSeason,
	seasonOver: boolean,
	confAbbrev: string | undefined,
) => {
	const out: string[] = [];
	if (ss.rank !== undefined) {
		out.push(`#${ss.rank} in the final Top 25`);
	}
	if (ss.confTourneyWon) {
		out.push(`won the ${confAbbrev ?? "conference"} tournament`);
	}
	if (ss.eventWon) {
		out.push(`won the ${ss.eventWon}`);
	}
	const tourney = g.get("collegeTourneyName") || "national tournament";
	if (ss.seed !== undefined) {
		const run =
			ss.playoffRoundsWon >= 0
				? schoolRoundsWonText(ss)
				: ss.tourneyOpening === "lost"
					? "lost in the opening round"
					: "";
		out.push(`${tourney}: ${ss.seed} seed${run ? `, ${run}` : ""}`);
	} else if (ss.secondSeed !== undefined) {
		out.push(
			`missed the ${tourney}; ${schoolSecondTourneyText(ss)} as a ${ss.secondSeed} seed`,
		);
	} else if (seasonOver) {
		out.push(`missed the ${tourney}`);
	}
	return out;
};

// His college career, up to and including `season`. Undefined for a player
// with no college lines (no college level, or he never played in school).
export const collegeRecapFor = ({
	p,
	season,
	schoolSeason,
	schoolName,
	confOf,
	seasonOver,
	feats,
}: {
	p: any;
	season: number;
	// The school's row that season, and its name when there is no row.
	schoolSeason: (tid: number, season: number) => RecapSchoolSeason | undefined;
	schoolName: (tid: number) => { name: string; abbrev: string } | undefined;
	confOf: (cid: number) => { name: string; abbrev: string } | undefined;
	seasonOver: (season: number) => boolean;
	feats: { season: number; text: string }[];
}): RecapCollege | undefined => {
	const rows = collegeStatsRows<any>(p.stats ?? []).filter(
		(row) => row.season <= season && num(row.gp) > 0,
	);
	if (rows.length === 0) {
		return undefined;
	}
	const bornYear = p.born?.year ?? season;
	const year0: number | undefined =
		p.school?.year0 ?? p.collegeYear0 ?? rows[0]!.season;

	const nameOf = (tid: number, yr: number) => {
		const ss = schoolSeason(tid, yr);
		if (ss) {
			return {
				name: [ss.region, ss.name].filter(Boolean).join(" "),
				abbrev: ss.abbrev,
			};
		}
		return schoolName(tid) ?? { name: `School ${tid}`, abbrev: `S${tid}` };
	};

	const bySeasonTid = new Map<string, { reg?: any; post?: any }>();
	for (const row of rows) {
		const key = `${row.season}|${row.tid}`;
		const entry = bySeasonTid.get(key) ?? {};
		entry[row.playoffs ? "post" : "reg"] = row;
		bySeasonTid.set(key, entry);
	}

	const seasons: RecapCollegeSeason[] = [];
	for (const [key, { reg, post }] of bySeasonTid) {
		const [yrText, tidText] = key.split("|");
		const yr = Number(yrText);
		const tid = Number(tidText);
		const ss = schoolSeason(tid, yr);
		const { name, abbrev } = nameOf(tid, yr);
		const conf = ss ? confOf(ss.cid) : undefined;
		const record = ss
			? `${ss.won}-${ss.lost}${
					num(ss.wonConf) + num(ss.lostConf) > 0
						? `, ${num(ss.wonConf)}-${num(ss.lostConf)} in conference`
						: ""
				}`
			: undefined;
		const nil = (p.school?.paid ?? []).find(
			(x: { season: number; sid: number }) =>
				x.season === yr && schoolTid(x.sid) === tid,
		)?.nil;
		seasons.push({
			season: yr,
			age: yr - bornYear,
			classYear: collegeClassLabel({ collegeYear0: year0 }, yr),
			school: name,
			abbrev,
			conf: conf?.name,
			record,
			finish: ss ? schoolSeasonFinish(ss, seasonOver(yr), conf?.abbrev) : [],
			stats: reg ? toRecapStats(reg, bornYear, abbrev, undefined) : undefined,
			postseason: post
				? toRecapStats(post, bornYear, abbrev, undefined)
				: undefined,
			...(typeof nil === "number" && nil > 0 ? { nil } : {}),
		});
	}
	seasons.sort((a, b) => a.season - b.season);

	// His recruitments (p.recruitments), up to this season: out of high
	// school, and each trip through the transfer portal.
	const recruitments = ((p.recruitments ?? []) as PlayerRecruitment[]).filter(
		(row) => row.season <= season,
	);
	const fullName = (sid: number) => schoolName(schoolTid(sid))?.name;
	const highSchool = recruitments.find((row) => !row.transfer);

	// Every change of school between seasons is a transfer (the portal), with
	// why he left if his trip through the portal says.
	const transfers: string[] = [];
	for (let i = 1; i < seasons.length; i += 1) {
		const prev = seasons[i - 1]!;
		const cur = seasons[i]!;
		if (prev.abbrev !== cur.abbrev || prev.school !== cur.school) {
			const trip = recruitments.find(
				(row) => row.transfer && row.season === prev.season,
			)?.transfer;
			const why = [
				...(trip?.released ? ["released"] : []),
				...(trip?.why ?? []).map((text) => text.toLowerCase()),
			];
			transfers.push(
				`after ${prev.season}: transferred from ${prev.school} to ${cur.school}${
					why.length > 0 ? ` (${why.join(", ")})` : ""
				}`,
			);
		}
	}

	const proSeasons = new Set<number>(
		(p.stats ?? [])
			.filter((row: any) => !isSchoolTid(row.tid))
			.map((row: any) => row.season),
	);
	const collegeSeasons = new Set(seasons.map((x) => x.season));
	const awards = (p.awards ?? [])
		.filter(
			(a: any) =>
				a.season <= season && isCollegeAward(a, collegeSeasons, proSeasons),
		)
		.map((a: any) => ({ season: a.season, type: a.type }));

	const last = seasons.at(-1)!;
	const draftYear = p.draft?.year;
	const left =
		p.school?.exit === "draft" &&
		typeof draftYear === "number" &&
		draftYear <= season
			? `left school after his ${CLASS_WORDS[last.classYear] ?? last.classYear} season (${last.season}) for the ${draftYear} draft`
			: undefined;

	const abbrevFor = (row: any) => nameOf(row.tid, row.season).abbrev;

	const stars = p.school?.stars ?? p.collegeStars;
	return {
		...(typeof stars === "number" && stars > 0 ? { stars } : {}),
		recruited: !!p.school?.recruited,
		...(highSchool?.rank !== undefined ? { rank: highSchool.rank } : {}),
		...(highSchool && highSchool.schools.length > 0
			? {
					offers: highSchool.schools.flatMap((x) => {
						const name = fullName(x.sid);
						return x.offer !== undefined && name ? [name] : [];
					}),
					visits: highSchool.schools.flatMap((x) => {
						const name = fullName(x.sid);
						return x.visit && name ? [name] : [];
					}),
				}
			: {}),
		seasons,
		career: careerLine(seasons.flatMap((x) => (x.stats ? [x.stats] : []))),
		postseason: careerLine(
			seasons.flatMap((x) => (x.postseason ? [x.postseason] : [])),
		),
		transfers,
		awards,
		feats: feats.filter((f) => f.season <= season),
		careerHighs: careerHighsFor({ stats: rows }, season, false, abbrevFor),
		...(left ? { left } : {}),
	};
};

// A player belongs to a season if the league had ratings for them that year -
// which covers everyone who was in the league at all, including players who
// never got off the bench and unsigned free agents. (Stats alone would miss
// them, and the ask was explicitly every player in the league.)
const ratingsForSeason = (p: any, season: number) =>
	p.ratings.find((r: any) => r.season === season);

// Award finishes, reconstructed by running the same ranking the game itself uses
// to hand out the awards. BBGM stores winners, not ballots, so this is the only
// way to know a player was fourth in MVP - and being fourth in MVP is a season's
// whole story for the player it happened to.
//
// Cached per season because the batches for one season all want the same answer
// and it walks every player in the league to get it.
const AWARD_RACE_DEPTH = 10;
let awardRaceCache:
	| { key: string; races: RecapAwardRace[]; ranks: Map<number, string[]> }
	| undefined;

export const getAwardRaces = async (
	season: number,
	abbrevByTid: Map<number, string>,
) => {
	const key = `${g.get("lid")}|${season}|${g.get("phase")}`;
	if (awardRaceCache?.key === key) {
		return awardRaceCache;
	}

	const races: RecapAwardRace[] = [];
	const ranks = new Map<number, string[]>();
	try {
		// Individual awards only: a named team ("All-League First Team") is not
		// a race a player is winning or losing.
		const candidates = (await getAwardCandidates(season)).awardCandidates
			.flat()
			.filter((race) => race.numTeams === undefined);
		for (const race of candidates) {
			const players = race.players.slice(0, AWARD_RACE_DEPTH);
			if (players.length === 0) {
				continue;
			}
			races.push({
				name: race.name,
				players: players.map((p: any) => ({
					name: p.name,
					abbrev: p.abbrev ?? abbrevByTid.get(p.tid) ?? "",
				})),
			});
			for (const [i, p] of players.entries()) {
				const list = ranks.get((p as any).pid) ?? [];
				list.push(`${race.name}|${i + 1}`);
				ranks.set((p as any).pid, list);
			}
		}
	} catch {
		// A season with no stats has no races. Never fail the prompt over it.
	}

	awardRaceCache = { key, races, ranks };
	return awardRaceCache;
};

// From the draft lottery onward, the phase is the offseason that FOLLOWS the
// season it's dated to, so a move made then is for the NEXT year: a player who
// signs in 2002 free agency plays his first game for that team in 2003. Dated
// as bare "2002 free agency" there is no way to tell that from a move made
// during the 2002 season, which leaves the AI unable to explain how a player
// got to the team he's playing for - or dating the move a year early.
const takesEffectNextSeason = (phase: number) => phase >= PHASE.DRAFT_LOTTERY;

export const describeTransaction = (
	t: any,
	abbrevByTid: Map<number, string>,
): string => {
	const team = abbrevByTid.get(t.tid) ?? `team ${t.tid}`;
	const phaseText = PHASE_TEXT[t.phase as keyof typeof PHASE_TEXT] ?? "";
	const when = `${t.season} ${phaseText}${
		takesEffectNextSeason(t.phase) ? ` (for ${t.season + 1})` : ""
	}`.trim();
	switch (t.type) {
		case "draft":
			return `${when}: drafted by ${team}${
				t.pickNum !== undefined ? ` (pick ${t.pickNum})` : ""
			}`;
		case "freeAgent":
			return `${when}: signed with ${team}`;
		case "trade":
			return `${when}: traded to ${team}${
				t.fromTid !== undefined
					? ` from ${abbrevByTid.get(t.fromTid) ?? `team ${t.fromTid}`}`
					: ""
			}`;
		case "godMode":
			return `${when}: moved to ${team} (God Mode)`;
		case "import":
			return `${when}: imported to ${team}`;
		case "sisyphus":
			return `${when}: assigned to ${team}`;
		default:
			return `${when}: ${String(t.type)} (${team})`;
	}
};

// Two separate passes, never one merged batch, because they are two different
// pieces of writing:
//
//   players    - everyone who actually played that season. A season recap.
//   draftPicks - that season's draft class, taken at the END of it. They have
//                no pro season to recap; the piece is entirely forward-looking,
//                built on what they did in college when they went.
//
// (Next season's class had a pass of its own, scouting reports written off the
// ratings, until Alex took it out on 2026-12-08: with the college level the
// prospects' own college pages already show who they are.)
export type RecapFilter = "players" | "draftPicks";

// The draft class of a given season - taken at the END of it, so they have not
// played a game in the league yet. Undrafted members of the class are included:
// going unpicked is part of that draft's story too.
const isThisDraftClass = (p: any, season: number) => p.draft?.year === season;

// Has the draft for this class actually been run? A class written up before its
// draft is a class nobody has been picked by, so every writeup is about a team
// the player may never join - and the draft-year section of a note is shown on
// the player's page off his draft line, which then reads as a report on a draft
// that has not happened.
export const draftIsComplete = (season: number) =>
	season < g.get("season") ||
	(season === g.get("season") && g.get("phase") > PHASE.DRAFT);

// Everyone one pass covers for a season, in a STABLE pid order, alongside the
// whole player universe the league context is built from.
//
// One player, one pass. The draft classes are checked FIRST and are
// mutually exclusive with the season recaps, so nobody can land in two batches
// or fall between them.
const getRecapPlayers = async (season: number, filter: RecapFilter) => {
	// activeAndRetired is "all except draft prospects", so on its own it leaves
	// out the very players the draft pass is about: a class that hasn't been
	// drafted yet is still sitting at PLAYER.UNDRAFTED and is invisible to it.
	// The class is fetched separately and merged in - and by draft year rather
	// than by tid, so it works the same whether the draft has happened yet or
	// the season is being backfilled years later.
	const [activeAndRetired, thisClass] = await Promise.all([
		idb.merged.players.getAll({ activeAndRetired: true }),
		idb.merged.players.getAll({ draftYear: season }),
	]);
	const byPid = new Map(activeAndRetired.map((p) => [p.pid, p]));
	for (const p of thisClass) {
		if (!byPid.has(p.pid)) {
			byPid.set(p.pid, p);
		}
	}
	const playersAll = [...byPid.values()];

	const pool = playersAll
		.filter((p: any) => {
			// The college level's players aren't in the pro league: those still
			// in school, and those who left it without reaching the draft
			// (graduated or quit).
			if (!onProSide(p)) {
				return false;
			}
			const drafted = isThisDraftClass(p, season);

			if (filter === "draftPicks") {
				return drafted;
			}
			// Next season's class isn't in the league yet either (backfilling
			// an old year, he has a ratings row from the season he was scouted).
			if (drafted || p.draft?.year === season + 1) {
				return false;
			}
			// Anyone who retired after this season is included even if the ratings
			// check misses them, since their retirement writeup is written from this
			// batch and there is no second pass that would catch them.
			return (
				ratingsForSeason(p, season) !== undefined || p.retiredYear === season
			);
		})
		.sort((a: any, b: any) => (a.pid ?? 0) - (b.pid ?? 0));

	return { playersAll, pool };
};

// Just the pool, for callers that only need to know who a pass covers - notably
// the undo, which has to strip writeups from exactly those players and nobody
// else.
export const getRecapPool = async ({
	season,
	filter = "players",
}: {
	season: number;
	filter?: RecapFilter;
}) => (await getRecapPlayers(season, filter)).pool;

// The college blocks of a batch: each school season his lines are in, read
// once for the batch.
const collegeRecaps = async (
	players: any[],
	season: number,
	featsByPid: Map<number, { season: number; text: string }[]>,
) => {
	const out = new Map<number, RecapCollege>();
	const withCollege = players.filter((p) =>
		(p.stats ?? []).some((row: any) => isSchoolTid(row.tid)),
	);
	if (withCollege.length === 0) {
		return out;
	}

	const schoolSeasons = new Map<string, RecapSchoolSeason | undefined>();
	for (const p of withCollege) {
		for (const row of p.stats) {
			const key = `${row.tid}|${row.season}`;
			if (
				isSchoolTid(row.tid) &&
				row.season <= season &&
				!schoolSeasons.has(key)
			) {
				schoolSeasons.set(
					key,
					(await idb.merged.teamSeasons.getByTidSeason(
						row.tid,
						row.season,
					)) as unknown as RecapSchoolSeason | undefined,
				);
			}
		}
	}
	const schools = new Map(
		(await idb.cache.schools.getAll()).map((s) => [schoolTid(s.sid), s]),
	);
	const confs = g.get("collegeConfs") ?? [];
	// A college season's postseason is over by the pros' playoffs.
	const seasonOver = (yr: number) =>
		yr < g.get("season") || g.get("phase") >= PHASE.PLAYOFFS;

	for (const p of withCollege) {
		const college = collegeRecapFor({
			p,
			season,
			schoolSeason: (tid, yr) => schoolSeasons.get(`${tid}|${yr}`),
			schoolName: (tid) => {
				const s = schools.get(tid);
				return s
					? { name: `${s.region} ${s.name}`, abbrev: s.abbrev }
					: undefined;
			},
			confOf: (cid) => confs.find((conf) => conf.cid === cid),
			seasonOver,
			feats: featsByPid.get(p.pid) ?? [],
		});
		if (college) {
			out.set(p.pid, college);
		}
	}
	return out;
};

export const getPlayerRecapData = async ({
	season,
	batchIndex = 0,
	filter = "players",
}: {
	season: number;
	batchIndex?: number;
	filter?: RecapFilter;
}): Promise<RecapPlayerBatch | undefined> => {
	const globalSettings = await getGlobalSettings();
	const batchSize = Math.max(
		1,
		globalSettings.recapMaxPlayers ?? DEFAULT_RECAP_MAX_PLAYERS,
	);

	const teams = await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: ["abbrev"],
		season,
		addDummySeason: true,
	});
	const abbrevByTid = new Map<number, string>();
	for (const t of teams) {
		abbrevByTid.set(t.tid, (t.seasonAttrs as any)?.abbrev ?? `T${t.tid}`);
	}

	const recapPlayers = await getRecapPlayers(season, filter);
	const { pool } = recapPlayers;
	// Pro careers only from here on: a player's college lines (rows with his
	// school's tid) are his COLLEGE block, never pro seasons, league leaders or
	// a team's rotation.
	const playersAll = recapPlayers.playersAll.map((p) => atLevel(p));

	const totalPlayers = pool.length;
	if (totalPlayers === 0) {
		return undefined;
	}

	const unwritten = pool.filter((p: any) => !hasSeasonNote(p.note, season));
	const alreadyWrittenTotal = totalPlayers - unwritten.length;

	// A draft class is off limits until its draft has been run.
	const notYet = filter === "draftPicks" && !draftIsComplete(season);

	// No batch to hand out: either the pass is finished, or it cannot run yet.
	// Every pass exists as a reminder that a season hasn't been written, so it
	// comes off the page the moment it has been - a finished year showing no
	// recap controls at all is the whole signal. The counts still travel, since
	// they are all the caller needs to offer to REMOVE what was already filed.
	if (notYet || unwritten.length === 0) {
		return {
			season,
			filter,
			notYet,
			leagueTeams: [],
			leaders: [],
			awardRaces: [],
			batchIndex: 0,
			batchCount: 0,
			batchSize,
			totalPlayers,
			alreadyWrittenTotal,
			players: [],
		};
	}

	// The batches are cut from WHAT IS LEFT, not from everyone. With six players
	// still missing a recap out of five hundred, the prompt is those six - not
	// two hundred of whom a hundred and ninety-four are already done.
	const inSeason = unwritten;

	const batchCount = Math.ceil(inSeason.length / batchSize);
	const clampedIndex = Math.min(Math.max(0, batchIndex), batchCount - 1);
	const sliceRaw = inSeason.slice(
		clampedIndex * batchSize,
		(clampedIndex + 1) * batchSize,
	);
	const slice = sliceRaw.map((p) => atLevel(p));

	// --- Team context -------------------------------------------------------
	// What each team was doing in each season the batch touches, so a career
	// reads with the stakes attached ("45-37, lost in the first round") rather
	// than as a column of numbers. Fetched by SEASON (all teams at once) rather
	// than per team-season, and only back as far as the batch's oldest career.
	let earliestSeason = season;
	for (const p of slice) {
		for (const row of (p as any).stats ?? []) {
			if (row.season < earliestSeason && row.gp > 0) {
				earliestSeason = row.season;
			}
		}
	}

	const playoffsByConfBySeason = await getPlayoffsByConfBySeason();
	const confNameByCid = new Map<number, string>();
	try {
		for (const conf of g.get("confs", season)) {
			confNameByCid.set(conf.cid, conf.name);
		}
	} catch {
		// Conference names are decoration; the standings still work without them.
	}
	const teamResultByKey = new Map<string, string>();
	const teamAbbrevByKey = new Map<string, string>();
	const leagueTeams: RecapLeagueTeam[] = [];
	let champion: string | undefined;

	for (let yr = earliestSeason; yr <= season; yr += 1) {
		let rows: any[];
		try {
			rows = await idb.merged.teamSeasons.getAll({ season: yr });
		} catch {
			continue;
		}

		let numPlayoffRounds = 4;
		try {
			numPlayoffRounds = g.get("numGamesPlayoffSeries", yr).length;
		} catch {
			// Fall back if that season's setting isn't available.
		}

		for (const ts of rows) {
			const result = helpers.roundsWonText({
				playoffRoundsWon: ts.playoffRoundsWon,
				numPlayoffRounds,
				playoffsByConf: playoffsByConfBySeason.get(yr),
				showMissedPlayoffs: true,
			});
			const key = `${yr}|${ts.tid}`;
			teamResultByKey.set(key, `${ts.won}-${ts.lost}, ${result}`);
			teamAbbrevByKey.set(key, ts.abbrev ?? `T${ts.tid}`);

			if (yr === season) {
				leagueTeams.push({
					abbrev: ts.abbrev ?? `T${ts.tid}`,
					region: ts.region,
					name: ts.name,
					won: ts.won,
					lost: ts.lost,
					result,
					conf: confNameByCid.get(ts.cid),
					roster: [],
				});
				if (ts.playoffRoundsWon >= numPlayoffRounds) {
					champion = ts.abbrev ?? `T${ts.tid}`;
				}
			}
		}
	}
	leagueTeams.sort((a, b) => b.won - a.won || a.lost - b.lost);

	// Rosters for the season being written, so a rookie's block can show the
	// team he actually landed on. Built from the players already in memory.
	const rosterByTid = new Map<number, RecapRosterSpot[]>();
	for (const p of playersAll as any[]) {
		const r = ratingsForSeason(p, season);
		if (!r) {
			continue;
		}
		const tids = new Set(
			(p.stats ?? [])
				.filter((row: any) => row.season === season && row.gp > 0)
				.map((row: any) => row.tid),
		);
		for (const tid of tids) {
			const list = rosterByTid.get(tid as number) ?? [];
			list.push({
				name: `${p.firstName} ${p.lastName}`,
				pos: r.pos ?? "",
				age: season - (p.born?.year ?? season),
				ovr: num(r.ovr),
				pot: num(r.pot),
			});
			rosterByTid.set(tid as number, list);
		}
	}
	for (const list of rosterByTid.values()) {
		list.sort((a, b) => b.ovr - a.ovr);
	}

	// --- League context, sent once for the whole batch -----------------------
	const abbrevForStatRow = (row: any) =>
		teamAbbrevByKey.get(`${row.season}|${row.tid}`) ??
		abbrevByTid.get(row.tid) ??
		`T${row.tid}`;

	const seasonTotals = seasonTotalsByPid(
		playersAll as any[],
		season,
		abbrevForStatRow,
	);
	const leaders = buildLeaders(seasonTotals);
	const leagueRanksByPid = leagueRanks(seasonTotals);

	const { races: awardRaces, ranks: awardRanks } = await getAwardRaces(
		season,
		abbrevByTid,
	);

	// Who each team actually played, by minutes. This is what lets a recap say
	// anything about a player's ROLE rather than just his numbers.
	const TEAMMATES_SHOWN = 8;
	const seasonRosterByAbbrev = new Map<string, RecapTeamPlayer[]>();
	for (const p of playersAll as any[]) {
		const r = ratingsForSeason(p, season);
		for (const row of p.stats ?? []) {
			if (row.season !== season || row.playoffs || num(row.gp) <= 0) {
				continue;
			}
			const abbrev = abbrevForStatRow(row);
			const gp = num(row.gp);
			const perGame = (v: number) => Math.round((v / gp) * 10) / 10;
			const list = seasonRosterByAbbrev.get(abbrev) ?? [];
			list.push({
				name: `${p.firstName} ${p.lastName}`,
				pos: r?.pos ?? "",
				age: season - (p.born?.year ?? season),
				gp,
				min: perGame(num(row.min)),
				pts: perGame(num(row.pts)),
				trb: perGame(num(row.trb) || num(row.orb) + num(row.drb)),
				ast: perGame(num(row.ast)),
			});
			seasonRosterByAbbrev.set(abbrev, list);
		}
	}
	for (const team of leagueTeams) {
		team.roster = (seasonRosterByAbbrev.get(team.abbrev) ?? [])
			.sort((a, b) => b.min - a.min)
			.slice(0, TEAMMATES_SHOWN);
	}

	// Statistical feats, indexed by pid. One fetch for the whole store rather
	// than per player.
	const featsByPid = new Map<number, { season: number; text: string }[]>();
	const collegeFeatsByPid = new Map<
		number,
		{ season: number; text: string }[]
	>();
	try {
		const allFeats = await idb.merged.playerFeats.getAll();
		for (const feat of allFeats as any[]) {
			// (A college game's feat goes in his college block.)
			const byPid = isSchoolTid(feat.tid) ? collegeFeatsByPid : featsByPid;
			const list = byPid.get(feat.pid) ?? [];
			list.push({
				season: feat.season,
				// The feat's own summary line if there is one, else a stat digest.
				text:
					typeof feat.name === "string" && typeof feat.stats === "object"
						? `${feat.stats.pts ?? 0} pts, ${
								// Feats store rebounds split, so a missing total is
								// not zero - it printed "0 reb" on every big night.
								feat.stats.trb ?? (feat.stats.orb ?? 0) + (feat.stats.drb ?? 0)
							} reb, ${feat.stats.ast ?? 0} ast${feat.won ? " (win)" : " (loss)"}`
						: "notable game",
			});
			byPid.set(feat.pid, list);
		}
	} catch {
		// Feats are a bonus; never fail the whole prompt over them.
	}

	// Anything that happened after the season being written must not reach the
	// prompt - see the note at the top of this file.
	const upTo = <T extends { season: number }>(rows: T[] | undefined) =>
		(rows ?? []).filter((row) => row.season <= season);

	const currentSeason = g.get("season");

	// College careers (the college level's), read off the raw players.
	const collegeOf = await collegeRecaps(sliceRaw, season, collegeFeatsByPid);
	const isCurrentSeason = season === currentSeason;

	const players: RecapPlayer[] = slice.map((p: any) => {
		const seasonRatings = ratingsForSeason(p, season);
		const bornYear = p.born?.year ?? season;

		const abbrevOf = (s: any): string =>
			teamAbbrevByKey.get(`${s.season}|${s.tid}`) ??
			abbrevByTid.get(s.tid) ??
			`T${s.tid}`;
		const statRows: RecapPlayerSeasonStats[] = upTo(p.stats)
			.filter((s: any) => s.gp > 0)
			.map((s: any) =>
				toRecapStats(
					s,
					bornYear,
					abbrevOf(s),
					s.playoffs ? undefined : teamResultByKey.get(`${s.season}|${s.tid}`),
				),
			);

		const ratingRows: RecapPlayerSeasonRatings[] = upTo(p.ratings).map(
			(r: any) => {
				const ratings: Record<string, number> = {};
				for (const key of RATINGS) {
					if (typeof r[key] === "number") {
						ratings[key] = r[key];
					}
				}
				return {
					season: r.season,
					age: r.season - bornYear,
					pos: r.pos ?? "",
					ovr: num(r.ovr),
					pot: num(r.pot),
					ratings,
				};
			},
		);

		// (His college awards are in his college block.)
		const college = collegeOf.get(p.pid);
		const collegeAwards = new Set(
			(college?.awards ?? []).map((a) => `${a.season}|${a.type}`),
		);
		const awards = upTo(p.awards)
			.filter((a: any) => !collegeAwards.has(`${a.season}|${a.type}`))
			.map((a: any) => ({
				season: a.season,
				type: a.type,
			}));

		// Where they actually were that season, from that season's stat rows. A
		// player with no games has no known team - p.tid is today's answer, not
		// that year's.
		const teamAbbrevs = [
			...new Set(
				statRows
					.filter((row) => row.season === season)
					.map((row) => row.abbrev),
			),
		];

		const retiredYear =
			typeof p.retiredYear === "number" && p.retiredYear <= season
				? p.retiredYear
				: undefined;

		let retiring: RecapRetirement | undefined;
		if (p.retiredYear === season) {
			const reg = statRows.filter((row) => !row.playoffs);
			const post = statRows.filter((row) => row.playoffs);

			const byTeam = new Map<
				string,
				{ abbrev: string; from: number; to: number; gp: number }
			>();
			for (const row of reg) {
				const existing = byTeam.get(row.abbrev);
				if (existing) {
					existing.from = Math.min(existing.from, row.season);
					existing.to = Math.max(existing.to, row.season);
					existing.gp += row.gp;
				} else {
					byTeam.set(row.abbrev, {
						abbrev: row.abbrev,
						from: row.season,
						to: row.season,
						gp: row.gp,
					});
				}
			}

			retiring = {
				ageAtRetirement: season - bornYear,
				seasonsPlayed: new Set(reg.map((row) => row.season)).size,
				firstSeason: reg[0]?.season,
				lastSeason: reg.at(-1)?.season,
				totalGP: reg.reduce((sum, row) => sum + row.gp, 0),
				peakOvr: ratingRows.reduce((max, r) => Math.max(max, r.ovr), 0),
				career: careerLine(reg),
				playoffs: careerLine(post),
				teams: [...byTeam.values()].sort((a, b) => a.from - b.from),
				rings: awards.filter((a: any) => String(a.type) === "Won Championship")
					.length,
				careerHighs: careerHighsFor(p, season, false, abbrevOf),
				playoffHighs: careerHighsFor(p, season, true, abbrevOf),
			};
		}

		return {
			pid: p.pid,
			name: `${p.firstName} ${p.lastName}`,
			pos: seasonRatings?.pos ?? "",
			age: season - bornYear,
			born: { year: bornYear, loc: p.born?.loc ?? "" },
			hgt: num(p.hgt),
			weight: num(p.weight),
			draft: {
				year: num(p.draft?.year),
				round: num(p.draft?.round),
				pick: num(p.draft?.pick),
				originalTid: num(p.draft?.originalTid),
				abbrev: abbrevByTid.get(p.draft?.tid),
			},
			teamAbbrevs,
			retiredYear,
			// Induction is an event with a season, so it truncates like the rest -
			// p.hof would announce a Hall of Fame career decades early.
			hof: awards.some((a: any) => String(a.type).includes("Hall of Fame")),
			contract: isCurrentSeason ? currentContractSummary(p) : undefined,
			injury:
				isCurrentSeason &&
				p.injury &&
				p.injury.type &&
				p.injury.type !== "Healthy"
					? {
							type: p.injury.type,
							gamesRemaining: num(p.injury.gamesRemaining),
						}
					: undefined,
			stats: statRows,
			ratings: ratingRows,
			seasonHighs: seasonHighsFor(p, season),
			awardFinishes: (awardRanks.get(p.pid) ?? []).map((entry) => {
				const [name, rank] = entry.split("|");
				return { name: name!, rank: Number(rank) };
			}),
			awards,
			transactions: upTo(p.transactions).map((t: any) =>
				describeTransaction(t, abbrevByTid),
			),
			injuries: upTo(p.injuries).map((i: any) => ({
				season: i.season,
				type: i.type,
				games: num(i.games),
			})),
			feats: (featsByPid.get(p.pid) ?? []).filter((f) => f.season <= season),
			draftInfo:
				p.draft?.year === season && p.draft?.round > 0
					? {
							round: num(p.draft.round),
							pick: num(p.draft.pick),
							overall:
								num(p.draft.round) > 0
									? (num(p.draft.round) - 1) * g.get("numActiveTeams") +
										num(p.draft.pick)
									: undefined,
							abbrev: abbrevByTid.get(p.draft.tid) ?? "?",
							teamResult: teamResultByKey.get(`${season}|${p.draft.tid}`),
							// Who he is joining. Capped: the top of the roster is what
							// shapes a rookie's role; the 14th man does not.
							roster: (rosterByTid.get(p.draft.tid) ?? [])
								.filter((spot) => spot.name !== `${p.firstName} ${p.lastName}`)
								.slice(0, 10),
						}
					: undefined,
			college,
			retiring,
			hooks: storyHooks({
				statRows,
				season,
				teamAbbrevs,
				teamRoster: (abbrev) => seasonRosterByAbbrev.get(abbrev) ?? [],
				name: `${p.firstName} ${p.lastName}`,
				leagueRanks: leagueRanksByPid.get(p.pid) ?? [],
				contractExp: isCurrentSeason
					? currentContractSummary(p)?.exp
					: undefined,
				draftYear: p.draft?.year,
			}),
			alreadyWritten: hasSeasonNote(p.note, season),
		};
	});

	return {
		season,
		filter,
		leagueTeams,
		champion,
		leaders,
		awardRaces,
		batchIndex: clampedIndex,
		batchCount,
		batchSize,
		totalPlayers,
		alreadyWrittenTotal,
		players,
	};
};
