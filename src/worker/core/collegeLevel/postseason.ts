import { addCollegeMop, doCollegeAwards } from "./awards.ts";
import { logAward } from "./events.ts";
import type {
	BracketGame,
	BracketSlot,
	CollegeBracket,
	CollegePostseason,
	CollegeScheduleGame,
	School,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { schoolTid, sidOfTid } from "../../../common/college.ts";
import { league } from "../index.ts";
import { EVENT_FIRST_DAY, EVENT_LAST_DAY } from "./schedule.ts";
import { finalPoll } from "./polls.ts";
import {
	getCollegeGame,
	schoolSeasonNow,
	schoolSeasonsNow,
	putSchoolSeason,
} from "./read.ts";

// THE POSTSEASON, and the early-season events: single-game brackets whose
// later games are made once the teams in them are known.
//
// - Early-season events (Feast Week, made-up names): about 30 neutral-site
//   events of 4 or 8 teams, mostly bigger programs, no two from one
//   conference. Everyone plays every day: winners on, losers into placing
//   games (an 8-team event is 3 games for everyone), a champion and an MVP.
// - Conference tournaments the week after the regular season: every team,
//   seeded by conference record, byes for the top seeds, the final on
//   Selection Sunday. The winner is the conference's automatic bid.
// - The national tournament (collegeTourneyName): automatic bids plus the
//   best at-large teams by a power rating and record, seeded 1-16 in four
//   regions on an S-curve (no two from a conference in a region's top lines
//   where it can be helped). Fields over 64 start with an opening round:
//   the lowest automatic bids play each other and the lowest at-large teams
//   play each other (the 2027 format, 76 teams: 12 games, Alex 12-04).
//   Then the 64 bracket, rounds on the real dates, the final on day 168
//   (early April). A Most Outstanding Player.
// - The second tournament (collegeSecondTourneyName, made-up name: the real
//   one is the NIT): the best teams left out of the national field, 32 by
//   default, seeded in one bracket. The better seed hosts until the
//   semifinals, which are at a neutral site with the final, two days apart
//   in early April. An MVP.
//
// State for the season is g.collegePostseason; each school's seed, region
// and rounds won go on its season row, and the MVPs get awards.

const EVENT_NAMES = [
	"Harbor Lights Classic",
	"Coral Bay Invitational",
	"Redwood Classic",
	"Lighthouse Invitational",
	"Pine Ridge Classic",
	"Silver Lake Showcase",
	"Northern Lights Classic",
	"Desert Bloom Invitational",
	"Bayside Classic",
	"Golden Prairie Classic",
	"Blue Water Invitational",
	"Cedar Hollow Classic",
	"Twin Rivers Classic",
	"Copper Canyon Classic",
	"Ironwood Invitational",
	"Palm Grove Classic",
	"Crystal Springs Classic",
	"Lakeshore Showcase",
	"Highland Invitational",
	"Seaside Classic",
	"Timberline Classic",
	"Sunset Shores Invitational",
	"Riverfront Classic",
	"Magnolia Classic",
	"Evergreen Invitational",
	"Starlight Classic",
	"Harvest Classic",
	"Frontier Invitational",
	"Cascade Classic",
	"Island Breeze Invitational",
	"Canyon Ridge Classic",
	"Stonebridge Classic",
];

// Chance a school plays in an early-season event, by conference tier.
const EVENT_CHANCE: Record<number, number> = {
	1: 0.85,
	2: 0.6,
	3: 0.3,
	4: 0.15,
};
const MAX_EIGHT_TEAM_EVENTS = 8;

export const CONF_FINAL_DAY = 146; // Mar 15, Selection Sunday
export const REGION_NAMES = ["East", "West", "South", "Midwest"];
export const TOURNEY_FIELDS = [76, 68, 65, 64];
// The national tournament's rounds: opening round, 64, 32, 16, 8, 4, final.
// Days per half of the bracket (the regions that meet in one semifinal).
const NATIONAL_DAYS: [number, number][] = [
	[148, 149],
	[150, 151],
	[152, 153],
	[157, 158],
	[159, 160],
	[166, 166],
	[168, 168],
];
// The second tournament's rounds (32 teams): Mar 18, 22, 26, Apr 1, 3.
const SECOND_DAYS = [149, 153, 157, 163, 165];
export const SECOND_FIELDS = [32, 16, 0];

// A region's 16 seeds in bracket order: 1 v 16, 8 v 9, ...
export const REGION_ORDER = [
	1, 16, 8, 9, 5, 12, 4, 13, 6, 11, 3, 14, 7, 10, 2, 15,
];
// Regions down the bracket: the 1 and 4 overall seeds' regions meet in one
// semifinal, the 2 and 3 in the other.
export const REGIONS_DOWN = [0, 3, 1, 2];

const firstGidAfterSchedule = (season: number) => season * 100000 + 90000;

// Seeds of a bracket of `size` (a power of two) in order: 1 v size, ...
export const bracketOrder = (size: number) => {
	let order = [1];
	while (order.length < size) {
		const m = order.length * 2;
		order = order.flatMap((s) => [s, m + 1 - s]);
	}
	return order;
};

const fromGame = (
	round: number,
	game: number,
	take: "W" | "L" = "W",
): BracketSlot => ({ from: { round, game, take } });

// The rest of a bracket after its first round: winners meet winners.
const winnersRounds = (
	first: number,
	days: (round: number, game: number) => number,
) => {
	const rounds: BracketGame[][] = [];
	let n = first;
	let r = 0;
	while (n > 1) {
		const games: BracketGame[] = [];
		for (let i = 0; i < n / 2; i++) {
			games.push({
				slots: [fromGame(r, 2 * i), fromGame(r, 2 * i + 1)],
				day: days(r + 1, i),
			});
		}
		rounds.push(games);
		n /= 2;
		r += 1;
	}
	return rounds;
};

// EARLY-SEASON EVENTS

const eventRounds = (sids: number[], day: number): BracketGame[][] => {
	const seeded = sids.map((sid, i) => ({ sid, seed: i + 1 }));
	const order = bracketOrder(sids.length);
	const first: BracketGame[] = [];
	for (let i = 0; i < order.length; i += 2) {
		first.push({
			slots: [seeded[order[i]! - 1]!, seeded[order[i + 1]! - 1]!],
			day,
		});
	}
	if (sids.length === 4) {
		return [
			first,
			[
				{
					slots: [fromGame(0, 0), fromGame(0, 1)],
					day: day + 1,
					label: "Final",
				},
				{
					slots: [fromGame(0, 0, "L"), fromGame(0, 1, "L")],
					day: day + 1,
					label: "3rd place",
				},
			],
		];
	}
	return [
		first,
		[
			{ slots: [fromGame(0, 0), fromGame(0, 1)], day: day + 1 },
			{ slots: [fromGame(0, 2), fromGame(0, 3)], day: day + 1 },
			{ slots: [fromGame(0, 0, "L"), fromGame(0, 1, "L")], day: day + 1 },
			{ slots: [fromGame(0, 2, "L"), fromGame(0, 3, "L")], day: day + 1 },
		],
		[
			{ slots: [fromGame(1, 0), fromGame(1, 1)], day: day + 2, label: "Final" },
			{
				slots: [fromGame(1, 0, "L"), fromGame(1, 1, "L")],
				day: day + 2,
				label: "3rd place",
			},
			{
				slots: [fromGame(1, 2), fromGame(1, 3)],
				day: day + 2,
				label: "5th place",
			},
			{
				slots: [fromGame(1, 2, "L"), fromGame(1, 3, "L")],
				day: day + 2,
				label: "7th place",
			},
		],
	];
};

// When the season's schedule is made: the events, their first games, and
// how many games each school in one plays (taken off its non-conference
// schedule).
export const makeEvents = (
	schools: Pick<School, "sid" | "cid" | "prestige">[],
	season: number,
) => {
	const tierByCid = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.tier]),
	);
	const chosen = schools
		.filter(
			(s) => Math.random() < (EVENT_CHANCE[tierByCid.get(s.cid) ?? 3] ?? 0.3),
		)
		.map((s) => ({ s, key: s.prestige + 24 * (Math.random() - 0.5) }))
		.sort((a, b) => b.key - a.key)
		.map(({ s }) => s);
	const n = Math.floor(chosen.length / 4) * 4;
	const pool = chosen.slice(0, n);
	const sizes: number[] = [];
	const eights = Math.min(MAX_EIGHT_TEAM_EVENTS, Math.floor(n / 8));
	for (let i = 0; i < eights; i++) {
		sizes.push(8);
	}
	for (let left = n - 8 * eights; left >= 4; left -= 4) {
		sizes.push(4);
	}

	const brackets: CollegeBracket[] = [];
	const eventGames = new Map<number, number>();
	for (const [i, size] of sizes.entries()) {
		const picked: typeof pool = [];
		for (let j = 0; j < pool.length && picked.length < size; j++) {
			const s = pool[j]!;
			if (!picked.some((other) => other.cid === s.cid)) {
				picked.push(s);
				pool.splice(j, 1);
				j -= 1;
			}
		}
		while (picked.length < size && pool.length > 0) {
			picked.push(pool.shift()!);
		}
		picked.sort((a, b) => b.prestige - a.prestige);
		const numRounds = Math.log2(size);
		const day =
			EVENT_FIRST_DAY +
			Math.floor(
				Math.random() * (EVENT_LAST_DAY - EVENT_FIRST_DAY + 2 - numRounds),
			);
		brackets.push({
			id: `event-${i}`,
			kind: "event",
			name: EVENT_NAMES[i % EVENT_NAMES.length]!,
			rounds: eventRounds(
				picked.map((s) => s.sid),
				day,
			),
		});
		for (const s of picked) {
			eventGames.set(s.sid, numRounds);
		}
	}
	const state: CollegePostseason = {
		season,
		brackets,
		nextGid: firstGidAfterSchedule(season),
	};
	return { state, eventGames };
};

// POWER RATING: points better than an average team on a neutral floor,
// from this season's margins (capped at 20, so running up a score doesn't
// count), each game adjusted for the opponent and home floor.
type PowerRatingGame = {
	neutralSite?: boolean;
	teams: readonly [{ tid: number; pts: number }, { tid: number; pts: number }];
};
export const powerRatings = (games: readonly PowerRatingGame[]) => {
	const HOME_EDGE = 3.3;
	const rating = new Map<number, number>();
	for (const game of games) {
		rating.set(sidOfTid(game.teams[0].tid), 0);
		rating.set(sidOfTid(game.teams[1].tid), 0);
	}
	for (let iter = 0; iter < 40; iter++) {
		const sum = new Map<number, number>();
		const count = new Map<number, number>();
		for (const game of games) {
			const [h, a] = game.teams;
			const hSid = sidOfTid(h.tid);
			const aSid = sidOfTid(a.tid);
			const margin = Math.max(-20, Math.min(20, h.pts - a.pts));
			const edge = game.neutralSite ? 0 : HOME_EDGE;
			sum.set(hSid, (sum.get(hSid) ?? 0) + margin - edge + rating.get(aSid)!);
			sum.set(aSid, (sum.get(aSid) ?? 0) - margin + edge + rating.get(hSid)!);
			count.set(hSid, (count.get(hSid) ?? 0) + 1);
			count.set(aSid, (count.get(aSid) ?? 0) + 1);
		}
		let mean = 0;
		for (const [sid, total] of sum) {
			rating.set(sid, total / count.get(sid)!);
			mean += total / count.get(sid)!;
		}
		mean /= Math.max(1, sum.size);
		for (const [sid, r] of rating) {
			rating.set(sid, r - mean);
		}
	}
	return rating;
};

// A season's results (just the scores, not the box scores).
const seasonGames = async (season: number) =>
	idb.merged.games.getAll(
		{ collegeSeason: season },
		{
			map: (game): PowerRatingGame => ({
				neutralSite: game.neutralSite,
				teams: [
					{ tid: game.teams[0].tid, pts: game.teams[0].pts },
					{ tid: game.teams[1].tid, pts: game.teams[1].pts },
				],
			}),
		},
	);

const schoolSeasonsBySid = async (season: number) =>
	new Map((await schoolSeasonsNow(season)).map((ss) => [sidOfTid(ss.tid), ss]));

const winPct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0.5;

// How the selection committee sees a team: power rating plus record.
const selectionScores = async (season: number) => {
	const ratings = powerRatings(await seasonGames(season));
	const scores = new Map<number, number>();
	for (const [sid, ss] of await schoolSeasonsBySid(season)) {
		scores.set(
			sid,
			(ratings.get(sid) ?? -20) + 12 * (winPct(ss.won, ss.lost) - 0.5),
		);
	}
	return scores;
};

// CONFERENCE TOURNAMENTS

const makeConfTourneys = async (
	season: number,
	scores: Map<number, number>,
): Promise<CollegeBracket[]> => {
	const seasons = await schoolSeasonsBySid(season);
	const confs = g.get("collegeConfs") ?? [];
	const brackets: CollegeBracket[] = [];
	for (const conf of confs) {
		const teams = [...seasons.values()]
			.filter((ss) => ss.cid === conf.cid)
			.sort(
				(a, b) =>
					winPct(b.wonConf, b.lostConf) - winPct(a.wonConf, a.lostConf) ||
					winPct(b.won, b.lost) - winPct(a.won, a.lost) ||
					(scores.get(sidOfTid(b.tid)) ?? 0) -
						(scores.get(sidOfTid(a.tid)) ?? 0),
			);
		if (teams.length === 0) {
			continue;
		}
		// Kept on the season rows, so a past season's bracket can be put
		// back together (views/collegeTournament.ts).
		for (const [i, ss] of teams.entries()) {
			ss.confSeed = i + 1;
			await putSchoolSeason(ss);
		}
		const bracket: CollegeBracket = {
			id: `conf-${conf.cid}`,
			kind: "confTourney",
			name: `${conf.name} Tournament`,
			cid: conf.cid,
			rounds: [],
		};
		if (teams.length === 1) {
			bracket.champion = sidOfTid(teams[0]!.tid);
			brackets.push(bracket);
			continue;
		}
		const size = 2 ** Math.ceil(Math.log2(teams.length));
		const numRounds = Math.log2(size);
		const dayOf = (round: number) => CONF_FINAL_DAY - (numRounds - 1 - round);
		const order = bracketOrder(size);
		const first: BracketGame[] = [];
		for (let i = 0; i < size; i += 2) {
			const slot = (seed: number): BracketSlot =>
				seed <= teams.length
					? { sid: sidOfTid(teams[seed - 1]!.tid), seed }
					: {};
			first.push({
				slots: [slot(order[i]!), slot(order[i + 1]!)],
				day: dayOf(0),
			});
		}
		bracket.rounds = [first, ...winnersRounds(size / 2, (r) => dayOf(r))];
		brackets.push(bracket);
	}
	return brackets;
};

// THE NATIONAL TOURNAMENT

export const tourneyField = () => {
	const teams = g.get("collegeTourneyTeams");
	return TOURNEY_FIELDS.includes(teams) ? teams : 76;
};

const permutations = (items: number[]): number[][] =>
	items.length <= 1
		? [items]
		: items.flatMap((x, i) =>
				permutations([...items.slice(0, i), ...items.slice(i + 1)]).map(
					(rest) => [x, ...rest],
				),
			);
const REGION_PERMUTATIONS = permutations([0, 1, 2, 3]);

type Entry = { sids: number[]; score: number };

const makeNational = async (
	season: number,
	confBrackets: CollegeBracket[],
	scores: Map<number, number>,
	cidBySid: Map<number, number>,
): Promise<CollegeBracket> => {
	const field = tourneyField();
	const score = (sid: number) => scores.get(sid) ?? -100;
	const autos = [
		...new Set(
			confBrackets
				.map((b) => b.champion)
				.filter((sid): sid is number => sid !== undefined),
		),
	]
		.slice(0, field)
		.sort((a, b) => score(b) - score(a));
	const autoSet = new Set(autos);
	const atLarge = [...scores.keys()]
		.filter((sid) => !autoSet.has(sid))
		.sort((a, b) => score(b) - score(a))
		.slice(0, field - autos.length);

	const openingGames = field - 64;
	const aqGames = Math.min(
		Math.ceil(openingGames / 2),
		Math.floor(autos.length / 2),
	);
	const alGames = Math.min(
		openingGames - aqGames,
		Math.floor(atLarge.length / 2),
	);
	const openingAq = autos.slice(autos.length - 2 * aqGames);
	const openingAl = atLarge.slice(atLarge.length - 2 * alGames);
	const opening = new Set([...openingAq, ...openingAl]);

	const entries: Entry[] = [];
	for (const sid of [...autos, ...atLarge]) {
		if (!opening.has(sid)) {
			entries.push({ sids: [sid], score: score(sid) });
		}
	}
	for (const group of [openingAq, openingAl]) {
		for (let i = 0; i + 1 < group.length; i += 2) {
			entries.push({
				sids: [group[i]!, group[i + 1]!],
				score: score(group[i]!),
			});
		}
	}
	entries.sort((a, b) => b.score - a.score);
	entries.length = Math.min(entries.length, 64);

	// Seed lines down the S-curve, each line's four spread over the regions
	// as the curve snakes, unless that puts conference mates together.
	const confsInRegion = [0, 1, 2, 3].map(() => new Map<number, number>());
	const placed = new Map<string, Entry>(); // `${region}-${seed}`
	for (let line = 0; line < 16; line++) {
		const four = entries.slice(4 * line, 4 * line + 4);
		const preferred = line % 2 === 0 ? [0, 1, 2, 3] : [3, 2, 1, 0];
		let best = preferred;
		let bestCost = Infinity;
		for (const perm of REGION_PERMUTATIONS) {
			let cost = 0;
			for (const [i, entry] of four.entries()) {
				const region = perm[i]!;
				for (const sid of entry.sids) {
					cost += 10 * (confsInRegion[region]!.get(cidBySid.get(sid)!) ?? 0);
				}
				cost += Math.abs(perm[i]! - preferred[i]!);
			}
			if (cost < bestCost) {
				bestCost = cost;
				best = perm;
			}
		}
		for (const [i, entry] of four.entries()) {
			const region = best[i]!;
			placed.set(`${region}-${line + 1}`, entry);
			for (const sid of entry.sids) {
				const cid = cidBySid.get(sid)!;
				confsInRegion[region]!.set(
					cid,
					(confsInRegion[region]!.get(cid) ?? 0) + 1,
				);
			}
		}
	}

	const half = (region: number) => (region === 0 || region === 3 ? 0 : 1);
	const openingRound: BracketGame[] = [];
	const first: BracketGame[] = [];
	const slotFor = (region: number, seed: number): BracketSlot => {
		const entry = placed.get(`${region}-${seed}`);
		if (!entry) {
			return {};
		}
		if (entry.sids.length === 1) {
			return { sid: entry.sids[0], seed };
		}
		openingRound.push({
			slots: [
				{ sid: entry.sids[0], seed },
				{ sid: entry.sids[1], seed },
			],
			day: 0,
			region,
		});
		return { ...fromGame(0, openingRound.length - 1), seed };
	};
	for (const region of REGIONS_DOWN) {
		for (let i = 0; i < 16; i += 2) {
			first.push({
				slots: [
					slotFor(region, REGION_ORDER[i]!),
					slotFor(region, REGION_ORDER[i + 1]!),
				],
				day: NATIONAL_DAYS[1]![half(region)],
				region,
			});
		}
	}
	for (const [i, game] of openingRound.entries()) {
		game.day = NATIONAL_DAYS[0]![i < openingRound.length / 2 ? 0 : 1];
	}
	// Rounds after the 64: games in bracket order, the first half of each
	// round being regions 0 and 3 (until the semifinals).
	const later = winnersRounds(32, (round, game) => {
		const games = 32 / 2 ** round;
		return NATIONAL_DAYS[round + 1]![game < games / 2 ? 0 : 1];
	});
	for (const games of later) {
		const perRegion = games.length / 4;
		for (const [i, game] of games.entries()) {
			if (perRegion >= 1) {
				game.region = REGIONS_DOWN[Math.floor(i / perRegion)];
			}
			// winnersRounds counts the 64 as round 0; here it's round 1.
			for (const slot of game.slots) {
				if (slot.from) {
					slot.from.round += 1;
				}
			}
		}
	}

	// Season rows: in the field, seed line, region.
	const seasons = await schoolSeasonsBySid(season);
	for (const [key, entry] of placed) {
		const [region, seed] = key.split("-").map(Number) as [number, number];
		for (const sid of entry.sids) {
			const ss = seasons.get(sid);
			if (ss) {
				ss.playoffRoundsWon = 0;
				ss.seed = seed;
				ss.tourneyRegion = region;
				if (entry.sids.length > 1) {
					ss.tourneyOpening = "lost";
				}
				await putSchoolSeason(ss);
			}
		}
	}

	return {
		id: "national",
		kind: "ncaa",
		name: g.get("collegeTourneyName") || "National Tournament",
		regions: REGION_NAMES,
		rounds: [openingRound, first, ...later],
	};
};

// THE SECOND TOURNAMENT

export const secondField = () => {
	const teams = g.get("collegeSecondTourneyTeams");
	return SECOND_FIELDS.includes(teams) ? teams : 32;
};

const makeSecond = async (
	season: number,
	national: CollegeBracket,
	scores: Map<number, number>,
): Promise<CollegeBracket | undefined> => {
	const field = secondField();
	if (field === 0) {
		return;
	}
	const inNational = new Set<number>();
	for (const round of national.rounds) {
		for (const game of round) {
			for (const slot of game.slots) {
				if (slot.sid !== undefined) {
					inNational.add(slot.sid);
				}
			}
		}
	}
	const teams = [...scores.keys()]
		.filter((sid) => !inNational.has(sid))
		.sort((a, b) => (scores.get(b) ?? 0) - (scores.get(a) ?? 0))
		.slice(0, field);
	if (teams.length < field) {
		return;
	}
	const order = bracketOrder(field);
	const first: BracketGame[] = [];
	for (let i = 0; i < field; i += 2) {
		first.push({
			slots: [
				{ sid: teams[order[i]! - 1], seed: order[i] },
				{ sid: teams[order[i + 1]! - 1], seed: order[i + 1] },
			],
			day: SECOND_DAYS.at(-Math.log2(field))!,
		});
	}
	const offset = SECOND_DAYS.length - Math.log2(field);
	const seasons = await schoolSeasonsBySid(season);
	for (const [i, sid] of teams.entries()) {
		const ss = seasons.get(sid);
		if (ss) {
			ss.secondSeed = i + 1;
			ss.secondRoundsWon = 0;
			await putSchoolSeason(ss);
		}
	}
	return {
		id: "second",
		kind: "nit",
		name: g.get("collegeSecondTourneyName") || "Invitational",
		rounds: [
			first,
			...winnersRounds(field / 2, (round) => SECOND_DAYS[offset + round]!),
		],
	};
};

// RESULTS

const gameScore = (p: Record<string, any>) =>
	p.pts +
	0.4 * p.fg -
	0.7 * p.fga -
	0.4 * (p.fta - p.ft) +
	0.7 * p.orb +
	0.3 * p.drb +
	p.stl +
	0.7 * p.ast +
	0.7 * p.blk -
	0.4 * p.pf -
	p.tov;

// The champion's best player over the bracket's games, and his numbers a
// game there.
const pickMvp = async (bracket: CollegeBracket, champion: number) => {
	const totals = new Map<
		number,
		{
			name: string;
			total: number;
			gp: number;
			pts: number;
			trb: number;
			ast: number;
		}
	>();
	for (const round of bracket.rounds) {
		for (const game of round) {
			if (game.gid === undefined) {
				continue;
			}
			const played = await getCollegeGame(game.gid);
			const team = played?.teams.find((t) => t.tid === schoolTid(champion));
			for (const p of team?.players ?? []) {
				const entry = totals.get(p.pid) ?? {
					name: p.name,
					total: 0,
					gp: 0,
					pts: 0,
					trb: 0,
					ast: 0,
				};
				entry.total += gameScore(p);
				if (p.min > 0) {
					entry.gp += 1;
				}
				entry.pts += p.pts;
				entry.trb += p.orb + p.drb;
				entry.ast += p.ast;
				totals.set(p.pid, entry);
			}
		}
	}
	let best:
		| {
				pid: number;
				name: string;
				total: number;
				gp: number;
				pts: number;
				trb: number;
				ast: number;
		  }
		| undefined;
	for (const [pid, entry] of totals) {
		if (!best || entry.total > best.total) {
			best = { pid, ...entry };
		}
	}
	return best;
};

const awardName = (bracket: CollegeBracket) =>
	bracket.kind === "ncaa"
		? `${bracket.name} Most Outstanding Player`
		: `${bracket.name} MVP`;

const finishBracket = async (bracket: CollegeBracket, season: number) => {
	const ss =
		bracket.champion === undefined
			? undefined
			: await schoolSeasonNow(bracket.champion, season);
	if (ss && (bracket.kind === "confTourney" || bracket.kind === "event")) {
		if (bracket.kind === "confTourney") {
			ss.confTourneyWon = true;
		} else {
			ss.eventWon = bracket.name;
		}
		await putSchoolSeason(ss);
	}
	const best = await pickMvp(bracket, bracket.champion!);
	if (!best) {
		return;
	}
	bracket.mvp = { pid: best.pid, name: best.name, sid: bracket.champion! };
	const p = await idb.cache.players.get(best.pid);
	if (p) {
		p.awards.push({ season, type: awardName(bracket) });
		await idb.cache.players.put(p);
		// (The news, as the pros' Finals MVP.)
		await logAward(p, bracket.champion!, awardName(bracket), {
			score: bracket.kind === "ncaa" ? 20 : bracket.kind === "event" ? 0 : 10,
		});
	}
	// The national tournament's MOP and each conference tournament's MVP go
	// on the season summary.
	if (
		bracket.kind === "ncaa" ||
		(bracket.kind === "confTourney" && bracket.cid !== undefined)
	) {
		const gp = Math.max(1, best.gp);
		await addCollegeMop(
			season,
			{
				pid: best.pid,
				sid: bracket.champion!,
				score: best.total,
				pts: best.pts / gp,
				trb: best.trb / gp,
				ast: best.ast / gp,
			},
			bracket.kind === "ncaa" ? undefined : bracket.cid,
		);
	}
};

const recordWin = async (
	bracket: CollegeBracket,
	round: number,
	sid: number,
	season: number,
) => {
	if (bracket.kind === "event") {
		return;
	}
	const ss = await schoolSeasonNow(sid, season);
	if (!ss) {
		return;
	}
	if (bracket.kind === "ncaa" && round === 0) {
		ss.tourneyOpening = "won";
	} else if (bracket.kind === "nit") {
		ss.secondRoundsWon = (ss.secondRoundsWon ?? 0) + 1;
	} else if (bracket.kind === "confTourney") {
		ss.confTourneyRoundsWon += 1;
	} else {
		ss.playoffRoundsWon = Math.max(0, ss.playoffRoundsWon) + 1;
	}
	await putSchoolSeason(ss);
};

const isEmpty = (slot: BracketSlot) =>
	slot.sid === undefined && slot.from === undefined;

const otherSid = (game: BracketGame, sid: number) =>
	game.slots[0].sid === sid ? game.slots[1].sid : game.slots[0].sid;

const seedOf = (game: BracketGame, sid: number) =>
	game.slots[0].sid === sid ? game.slots[0].seed : game.slots[1].seed;

// Moves every bracket on as far as the results allow and schedules the
// games whose teams are now known. Returns whether it scheduled any.
const advanceBracket = async (
	bracket: CollegeBracket,
	state: CollegePostseason,
	season: number,
) => {
	let scheduled = false;
	let changed = false;
	for (const [r, games] of bracket.rounds.entries()) {
		for (const game of games) {
			for (const slot of game.slots) {
				if (slot.sid === undefined && slot.from) {
					const source = bracket.rounds[slot.from.round]?.[slot.from.game];
					if (source?.winner !== undefined) {
						const sid =
							slot.from.take === "W"
								? source.winner
								: otherSid(source, source.winner);
						if (sid !== undefined) {
							slot.sid = sid;
							slot.seed ??= seedOf(source, sid);
							changed = true;
						}
					}
				}
			}
			if (game.winner !== undefined) {
				continue;
			}
			const [a, b] = game.slots;
			if (isEmpty(a) || isEmpty(b)) {
				// A bye (or nobody at all).
				const sid = a.sid ?? b.sid;
				if (sid !== undefined && (isEmpty(a) || isEmpty(b))) {
					game.winner = sid;
					changed = true;
				}
				continue;
			}
			if (game.gid !== undefined) {
				const played = await getCollegeGame(game.gid);
				if (played) {
					game.winner = sidOfTid(played.won.tid);
					game.pts = game.slots.map(
						(slot) =>
							played.teams.find(
								(t) => slot.sid !== undefined && t.tid === schoolTid(slot.sid),
							)?.pts ?? 0,
					) as [number, number];
					await recordWin(bracket, r, game.winner, season);
					changed = true;
				}
				continue;
			}
			if (a.sid !== undefined && b.sid !== undefined) {
				const aHome =
					(a.seed ?? 99) === (b.seed ?? 99)
						? Math.random() < 0.5
						: (a.seed ?? 99) < (b.seed ?? 99);
				// The second tournament: the better seed hosts until the
				// semifinals.
				const atHome = bracket.kind === "nit" && r < bracket.rounds.length - 2;
				const scheduleGame: CollegeScheduleGame = {
					gid: state.nextGid++,
					day: game.day,
					homeTid: schoolTid(aHome ? a.sid : b.sid),
					awayTid: schoolTid(aHome ? b.sid : a.sid),
					kind: bracket.kind,
					neutralSite: atHome ? undefined : true,
				};
				game.gid = scheduleGame.gid;
				await idb.cache.schedule.put(scheduleGame);
				scheduled = true;
				changed = true;
			}
		}
	}
	const final = bracket.rounds.at(-1)?.[0];
	if (bracket.champion === undefined && final?.winner !== undefined) {
		bracket.champion = final.winner;
		await finishBracket(bracket, season);
		changed = true;
	}
	return { scheduled, changed };
};

const regularSeasonOver = async (state: CollegePostseason) => {
	if (
		state.brackets.some((b) => b.kind === "event" && b.champion === undefined)
	) {
		return false;
	}
	for (const game of await idb.cache.collegeSchedule()) {
		if (game.kind === "reg" || game.kind === "conf" || game.kind === "event") {
			return false;
		}
	}
	return true;
};

export const advancePostseason = async () => {
	const season = g.get("season");
	const saved = g.get("collegePostseason");
	const state: CollegePostseason =
		saved?.season === season
			? structuredClone(saved)
			: { season, brackets: [], nextGid: firstGidAfterSchedule(season) };
	let scheduled = false;
	let changed = saved?.season !== season;

	const advanceAll = async () => {
		for (const bracket of state.brackets) {
			const out = await advanceBracket(bracket, state, season);
			scheduled ||= out.scheduled;
			changed ||= out.changed;
		}
	};
	await advanceAll();

	const confBrackets = state.brackets.filter((b) => b.kind === "confTourney");
	if (confBrackets.length === 0 && (await regularSeasonOver(state))) {
		// The season's awards, as the real ones come out before the
		// tournaments (awards.ts).
		await doCollegeAwards(season);
		const scores = await selectionScores(season);
		state.brackets.push(...(await makeConfTourneys(season, scores)));
		changed = true;
		await advanceAll();
	} else if (
		confBrackets.length > 0 &&
		confBrackets.every((b) => b.champion !== undefined) &&
		!state.brackets.some((b) => b.kind === "ncaa")
	) {
		const scores = await selectionScores(season);
		const cidBySid = new Map(
			(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
		);
		const national = await makeNational(season, confBrackets, scores, cidBySid);
		state.brackets.push(national);
		const second = await makeSecond(season, national, scores);
		if (second) {
			state.brackets.push(second);
		}
		changed = true;
		await advanceAll();
	}

	const national = state.brackets.find((b) => b.kind === "ncaa");
	const wasDone = saved?.brackets.find((b) => b.kind === "ncaa")?.champion;
	if (changed) {
		await league.setGameAttributes({ collegePostseason: state });
	}
	if (national?.champion !== undefined && wasDone === undefined) {
		// The final poll, after the title game, as real voters do.
		await finalPoll(NATIONAL_DAYS.at(-1)![0]);
	}
	return scheduled;
};
