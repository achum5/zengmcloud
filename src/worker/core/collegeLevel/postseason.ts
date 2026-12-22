import { addCollegeMop, doCollegeAwards } from "./awards.ts";
import { logAward } from "./events.ts";
import type {
	BracketGame,
	BracketSlot,
	CollegeBracket,
	CollegeScheduleGame,
	School,
} from "../../../common/collegeTypes.ts";
import type {
	CollegePlayoffInfo,
	LiveShown,
	PlayoffSeries,
	PlayoffSeriesTeam,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import {
	addGameToSeries,
	getNextRoundMatchups,
	getPlayInWinnerLoser,
	placePlayInWinner,
	seriesIsNotOver,
	seriesWinner,
	setNextRound,
} from "../season/playoffBracket.ts";
import { chunk } from "../../../common/utils.ts";
import { sidOfTid } from "../../../common/college.ts";
import { orderSchoolsByConf } from "../../util/orderTeams.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	bracketOrder,
	collegePlayoffRow,
	type CollegePlayoffSeries,
	REGION_NAMES,
	REGION_ORDER,
	REGIONS_DOWN,
} from "../../../common/collegePlayoffSeries.ts";

export { bracketOrder, REGION_NAMES, REGION_ORDER, REGIONS_DOWN };
import {
	collegeRegionNames,
	confTourneyName,
	type CollegeEventWhen,
} from "../../../common/collegeTourneyNames.ts";
import {
	builtInConfKey,
	collegeCalendar,
	confProfile,
	confTourneyDays,
	confTourneyRounds,
	SECOND_24_FROM,
	type CollegeCalendar,
} from "./calendar.ts";
import { confMainStart } from "./leaguePlay.ts";
import { collegeShowcases, showcaseGames } from "./schedule.ts";
import { finalPoll } from "./polls.ts";
import { tournamentSite } from "./sites.ts";
import { collegeEfficiency } from "./efficiency.ts";
import {
	getCollegeGame,
	getCollegeSeasonTournaments,
	lastCollegeGameDay,
	schoolSeasonNow,
	schoolSeasonsNow,
	putSchoolSeason,
} from "./read.ts";

// THE POSTSEASON, and the early-season events: single-game brackets whose
// later games are made once the teams in them are known.
//
// - Early-season events (made-up names): about 30 neutral-site events of 4
//   or 8 teams, mostly bigger programs, no two from one conference, most
//   in Thanksgiving week and the rest the week before, on the nights real
//   ones use (Mon-Wed, Wed-Fri, Thu-Fri-Sun...). Winners on, losers into
//   placing games (an 8-team event is 3 games for everyone), a champion and
//   an MVP.
// - Conference tournaments: each made once its conference's regular season
//   is over, on its own real nights (calendar.ts profiles: low-majors the
//   week before Selection Sunday, power leagues finishing Saturday or
//   Sunday of it), its real field (Ivy top 4, MAC top 8, ACC/Big Ten 15...),
//   seeded by conference record, byes for the top seeds (big ones a ladder:
//   top 4 straight to the quarterfinals), early rounds at the better seed's
//   home where real ones are. The winner is the automatic bid.
// - The national tournament (collegeTourneyName): automatic bids plus the
//   best at-large teams by a power rating and record, seeded 1-16 in four
//   regions on an S-curve (no two from a conference in a region's top lines
//   where it can be helped). Fields over 64 start with an opening round:
//   the lowest automatic bids play each other and the lowest at-large teams
//   play each other (the 2027 format, 76 teams: 12 games, Alex 12-04).
//   Then the 64 bracket, rounds on the real nights of the season
//   (calendar.ts), the title game on the Monday. A Most Outstanding Player.
// - The second tournament (collegeSecondTourneyName, made-up name: the real
//   one is the NIT), seeded in one bracket, an MVP. From 2027 the real
//   one's 24-team format (pickSecond24): the first four left out of the
//   national field, exempt bids for the top conferences, regular season
//   champions ranked well enough, the rest at large; seeds 1-8 wait for the
//   winners of the 8 first round games; every round but the final on
//   campus (the better seed's, an exempt team's first game at home), the
//   final the Sunday of Final Four week. Before 2027 (or set to 32), the
//   best 32 left out: the better seed hosts until the semifinals (Tue/Wed,
//   Sat/Sun, Tue/Wed), which are at a neutral site the Thursday of Final
//   Four week, the final that Sunday.
//
// Each tournament is drawn up as a bracket (below) and from then on is a row
// of the pros' playoffSeries store (common/collegePlayoffSeries.ts), played
// from that row as the pros' playoffs are (advancePostseason); each school's
// seed, region and rounds won go on its season row, and the MVPs get awards.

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
	// (About 40 events a season: more names than that, so none repeats.)
	"Granite Peak Classic",
	"Willow Creek Invitational",
	"Ocean Crest Classic",
	"Summit Showcase",
	"Maple Grove Classic",
	"Sandstone Invitational",
	"Silver Pines Invitational",
	"Red Mesa Classic",
	"Juniper Invitational",
	"Driftwood Classic",
	"Thunder Valley Classic",
	"Aurora Showcase",
	"Harborview Invitational",
	"Prairie Wind Classic",
	"Sugar Sand Invitational",
	"Old Mill Classic",
	"Coastline Invitational",
	"Lantern Bay Classic",
	"Sagebrush Classic",
	"Foxglove Invitational",
];

// Chance a school plays in an early-season event, by conference tier.
// Real 2025-26: 80% of power schools in one, 85% of high-majors, half the
// mid-majors, a third of the low-majors.
const EVENT_CHANCE: Record<number, number> = {
	1: 0.8,
	2: 0.82,
	3: 0.48,
	4: 0.35,
};
const MAX_EIGHT_TEAM_EVENTS = 12;

export const TOURNEY_FIELDS = [76, 68, 65, 64];
// Days of the tournaments in rows made before the real calendar (version
// 99, its rows have no nights): the conference finals, the national
// tournament's rounds (opening round, 64, 32, 16, 8, 4, final; days per half
// of the bracket, the regions that meet in one semifinal), the second
// tournament's (32 teams), the events' window.
const LEGACY_CONF_FINAL_DAY = 146;
const LEGACY_NATIONAL_DAYS: [number, number][] = [
	[148, 149],
	[150, 151],
	[152, 153],
	[157, 158],
	[159, 160],
	[166, 166],
	[168, 168],
];
const LEGACY_SECOND_DAYS = [149, 153, 157, 163, 165];
const LEGACY_EVENT_FIRST_DAY = 33;
export const SECOND_FIELDS = [24, 32, 16, 0];

const firstGidAfterSchedule = (season: number) => season * 100000 + 90000;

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

export const eventRounds = (
	sids: number[],
	days: number[],
): BracketGame[][] => {
	const day = days[0]!;
	const dayAt = (r: number) => days[r] ?? day + r;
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
					day: dayAt(1),
					label: "Final",
				},
				{
					slots: [fromGame(0, 0, "L"), fromGame(0, 1, "L")],
					day: dayAt(1),
					label: "3rd place",
				},
			],
		];
	}
	return [
		first,
		[
			{ slots: [fromGame(0, 0), fromGame(0, 1)], day: dayAt(1) },
			{ slots: [fromGame(0, 2), fromGame(0, 3)], day: dayAt(1) },
			{ slots: [fromGame(0, 0, "L"), fromGame(0, 1, "L")], day: dayAt(1) },
			{ slots: [fromGame(0, 2, "L"), fromGame(0, 3, "L")], day: dayAt(1) },
		],
		[
			{
				slots: [fromGame(1, 0), fromGame(1, 1)],
				day: dayAt(2),
				label: "Final",
			},
			{
				slots: [fromGame(1, 0, "L"), fromGame(1, 1, "L")],
				day: dayAt(2),
				label: "3rd place",
			},
			{
				slots: [fromGame(1, 2), fromGame(1, 3)],
				day: dayAt(2),
				label: "5th place",
			},
			{
				slots: [fromGame(1, 2, "L"), fromGame(1, 3, "L")],
				day: dayAt(2),
				label: "7th place",
			},
		],
	];
};

// An event's nights, as real ones go (2025-26's, by week): most in Feast
// Week, 8 teams Mon-Wed (Maui style), Wed-Fri or Thu-Fri-Sun (Bahamas
// style), or Mon-Tue-Thu; some the weekend before; 4 teams two nights,
// a few in the two weeks before that and in the week before Christmas.
// Thanksgiving Day itself has only a few games.
const eventNights = (
	calendar: CollegeCalendar,
	size: number,
	// A School Info file's event: the week before Feast Week (or earlier),
	// Feast Week, the week before Christmas.
	when?: CollegeEventWhen,
): number[] => {
	const tg = calendar.thanksgiving;
	const xmasWeek = Math.min(...calendar.noGames) - 6;
	const all: { days: number[]; share: number; when: CollegeEventWhen }[] =
		size === 8
			? [
					{ days: [tg - 3, tg - 2, tg - 1], share: 4, when: "feast" },
					{ days: [tg - 1, tg + 1, tg + 3], share: 3, when: "feast" },
					{ days: [tg + 1, tg + 2, tg + 3], share: 1, when: "feast" },
					{ days: [tg - 3, tg - 2, tg], share: 1, when: "feast" },
					{ days: [tg - 6, tg - 5, tg - 4], share: 2, when: "early" },
					// (Only a file's December event: Frisco, Honolulu.)
					{
						days: [xmasWeek, xmasWeek + 1, xmasWeek + 3],
						share: 0,
						when: "xmas",
					},
				]
			: [
					{ days: [tg - 3, tg - 2], share: 3, when: "feast" },
					{ days: [tg - 2, tg - 1], share: 2, when: "feast" },
					{ days: [tg + 1, tg + 2], share: 2, when: "feast" },
					{ days: [tg + 2, tg + 3], share: 1, when: "feast" },
					{ days: [tg - 7, tg - 6], share: 2, when: "early" },
					{ days: [tg - 6, tg - 4], share: 1, when: "early" },
					{ days: [tg - 14, tg - 13], share: 1, when: "early" },
					{ days: [tg - 13, tg - 11], share: 1, when: "early" },
					{ days: [xmasWeek, xmasWeek + 1], share: 1, when: "xmas" },
				];
	const options = when
		? all
				.filter((o) => o.when === when)
				.map((o) => ({ ...o, share: o.share || 1 }))
		: all;
	let r = Math.random() * options.reduce((sum, o) => sum + o.share, 0);
	for (const option of options) {
		r -= option.share;
		if (r <= 0) {
			return option.days;
		}
	}
	return options[0]!.days;
};

// When the season's schedule is made: the events, their first games, and
// each school in one's event nights (its games taken off its
// non-conference schedule, its nights kept free around them).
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
	// A School Info file's events (most prestigious first), else the game's
	// own: as many 8-school ones as fit (up to 12), the rest of 4.
	const fileEvents = g.get("collegeTourneyNames")?.events ?? [];
	const plan: { size: number; name: string; when?: CollegeEventWhen }[] =
		fileEvents.filter((e) => e.size === 4 || e.size === 8);
	if (plan.length === 0) {
		const eights = Math.min(MAX_EIGHT_TEAM_EVENTS, Math.floor(n / 8));
		for (let i = 0; i < eights; i++) {
			plan.push({ size: 8, name: "" });
		}
		for (let left = n - 8 * eights; left >= 4; left -= 4) {
			plan.push({ size: 4, name: "" });
		}
		for (const [i, event] of plan.entries()) {
			event.name = EVENT_NAMES[i % EVENT_NAMES.length]!;
		}
	}

	const brackets: CollegeBracket[] = [];
	const calendar = collegeCalendar(season);
	const eventDays = new Map<number, number[]>();
	// A conference whose league play has a night in or next to an event's
	// isn't in it (the week before Christmas: the Big East's early rounds,
	// the travel-partner leagues' first weekend).
	const confs = g.get("collegeConfs") ?? [];
	const confSize = new Map<number, number>();
	for (const s of schools) {
		confSize.set(s.cid, (confSize.get(s.cid) ?? 0) + 1);
	}
	const profiles = new Map<number, ReturnType<typeof confProfile>>();
	const leagueBusy = (cid: number, days: number[]) => {
		let profile = profiles.get(cid);
		if (!profile) {
			const conf = confs.find((c) => c.cid === cid);
			profile = confProfile(conf, confSize.get(cid) ?? 0);
			profiles.set(cid, profile);
		}
		const from = Math.min(...days) - 1;
		const to = Math.max(...days) + 1;
		return (
			confMainStart(calendar, profile) <= to + (profile.pods ? 14 : 0) ||
			(profile.early ?? []).some((round) =>
				round.some((d) => {
					const day = calendar.thanksgiving + d;
					return day >= from && day <= to;
				}),
			)
		);
	};
	// A school in a showcase isn't in an event on or next to its night.
	const showcaseDays = new Map<number, number[]>();
	for (const showcase of collegeShowcases()) {
		const { day, games } = showcaseGames(showcase, season);
		for (const sid of games.flat()) {
			showcaseDays.set(sid, [...(showcaseDays.get(sid) ?? []), day]);
		}
	}
	const showcaseBusy = (sid: number, days: number[]) =>
		(showcaseDays.get(sid) ?? []).some((day) =>
			days.some((d) => Math.abs(d - day) <= 1),
		);
	for (const [i, { size, name, when }] of plan.entries()) {
		const days = eventNights(calendar, size, when);
		const picked: typeof pool = [];
		for (const s of pool) {
			if (picked.length === size) {
				break;
			}
			if (
				!picked.some((other) => other.cid === s.cid) &&
				!leagueBusy(s.cid, days) &&
				!showcaseBusy(s.sid, days)
			) {
				picked.push(s);
			}
		}
		if (picked.length < size) {
			// Not enough schools from different conferences left: not this
			// one (the rest play a normal non-conference schedule).
			continue;
		}
		for (const s of picked) {
			pool.splice(pool.indexOf(s), 1);
		}
		picked.sort((a, b) => b.prestige - a.prestige);
		brackets.push({
			id: `event-${i}`,
			kind: "event",
			name,
			rounds: eventRounds(
				picked.map((s) => s.sid),
				days,
			),
		});
		for (const s of picked) {
			eventDays.set(s.sid, days);
		}
	}
	return { brackets, eventDays };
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
const seasonGames = async (season: number, liveShown?: LiveShown) =>
	(
		await idb.merged.games.getAll(
			{ collegeSeason: season },
			{
				map: (game): PowerRatingGame & { gid: number } => ({
					gid: game.gid,
					neutralSite: game.neutralSite,
					teams: [
						{ tid: game.teams[0].tid, pts: game.teams[0].pts },
						{ tid: game.teams[1].tid, pts: game.teams[1].pts },
					],
				}),
			},
		)
	).filter((game) => !liveShown?.hides(game.gid));

// (liveShown: pages only, a game still being played live isn't in them yet -
// util/liveGameShown.ts. Here and in the projections below.)
const schoolSeasonsBySid = async (season: number, liveShown?: LiveShown) =>
	new Map(
		(await schoolSeasonsNow(season)).map((ss) => [
			sidOfTid(ss.tid),
			liveShown ? liveShown.teamSeason(ss) : ss,
		]),
	);

// The season's tournaments, as a page projecting the rest has them.
const tournamentsShown = async (season: number, liveShown?: LiveShown) => {
	const rows = await getCollegeSeasonTournaments(season);
	return liveShown
		? rows.flatMap((row) => liveShown.playoffSeries(row) ?? [])
		: rows;
};

const winPct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0.5;

// How the selection committee sees a team: power rating plus record.
const selectionScores = async (season: number, liveShown?: LiveShown) => {
	const ratings = powerRatings(await seasonGames(season, liveShown));
	const scores = new Map<number, number>();
	for (const [sid, ss] of await schoolSeasonsBySid(season, liveShown)) {
		scores.set(
			sid,
			(ratings.get(sid) ?? -20) + 12 * (winPct(ss.won, ss.lost) - 0.5),
		);
	}
	return scores;
};

// CONFERENCE TOURNAMENTS

// Where each seed starts in a ladder bracket of `numRounds` rounds: the
// first-round slots in order (0 = nobody). The quarterfinals are a normal
// 8-team bracket; below them seeds 5-8 play a round earlier against the
// winners of 9-12 v 13-16 (each seed's opponent the one as far from the
// bottom of the next group of 4), and so on down.
export const ladderSlots = (n: number, numRounds: number) => {
	const depth = numRounds - 3;
	const group = (seed: number) => (seed <= 4 ? 0 : Math.floor((seed - 1) / 4));
	const slots = (seed: number, level: number): number[] => {
		if (level === depth) {
			return [seed <= n ? seed : 0];
		}
		const half = 2 ** (depth - level - 1);
		const opp = 8 * (level + 1) + 9 - seed;
		const below =
			group(seed) === level + 1 && opp <= n
				? slots(opp, level + 1)
				: new Array<number>(half).fill(0);
		return [...slots(seed, level + 1), ...below];
	};
	return bracketOrder(8).flatMap((seed) => slots(seed, 0));
};

// A conference's tournament, made once its regular season is over (or,
// `projected`, as it would be if the regular season ended now: nothing
// written).
const makeConfTourney = async (
	conf: { cid: number; name: string; tier: 1 | 2 | 3 | 4; tourney?: string },
	season: number,
	afterDay: number,
	projected = false,
	seasonsIn?: Awaited<ReturnType<typeof schoolSeasonsBySid>>,
	orderedIn?: Awaited<ReturnType<typeof orderSchoolsByConf>>,
): Promise<CollegeBracket | undefined> => {
	const seasons = seasonsIn ?? (await schoolSeasonsBySid(season));
	// Seeded in standings order (orderTeams: the real conferences'
	// tiebreakers), as the standings page shows it, afresh even if a
	// projection was kept.
	const ordered =
		orderedIn ?? (await orderSchoolsByConf(season, { seeds: false }));
	const teams = (ordered.get(conf.cid) ?? []).flatMap((t) => {
		const ss = seasons.get(sidOfTid(t.tid));
		return ss && ss.cid === conf.cid ? [ss] : [];
	});
	if (teams.length === 0 || (projected && teams.length === 1)) {
		return;
	}
	// Kept on the season rows too (the bracket itself is a playoffSeries
	// row: collegeLevel/playoffSeries.ts).
	if (!projected) {
		for (const [i, ss] of teams.entries()) {
			ss.confSeed = i + 1;
			await putSchoolSeason(ss);
		}
	}
	const bracket: CollegeBracket = {
		id: `conf-${conf.cid}`,
		kind: "confTourney",
		name: confTourneyName(conf),
		cid: conf.cid,
		rounds: [],
	};
	if (teams.length === 1) {
		bracket.champion = sidOfTid(teams[0]!.tid);
		return bracket;
	}
	const profile = confProfile(conf, teams.length);
	const field =
		profile.field > 0 ? Math.min(profile.field, teams.length) : teams.length;
	const numRounds = confTourneyRounds(field);
	const nights = latePairs(
		confTourneyDays(collegeCalendar(season), profile, numRounds),
		afterDay,
	);
	// A round's game for the first or second half of its bracket.
	const dayOf = (round: number, game: number, games: number) =>
		nights[round]![game < games / 2 ? 0 : 1];
	const order =
		field <= 8 ? bracketOrder(2 ** numRounds) : ladderSlots(field, numRounds);
	const first: BracketGame[] = [];
	for (let i = 0; i < order.length; i += 2) {
		const slot = (seed: number): BracketSlot =>
			seed >= 1 && seed <= field
				? { sid: sidOfTid(teams[seed - 1]!.tid), seed }
				: {};
		first.push({
			slots: [slot(order[i]!), slot(order[i + 1]!)],
			day: dayOf(0, i / 2, order.length / 2),
		});
	}
	bracket.rounds = [
		first,
		...winnersRounds(order.length / 2, (r, i) =>
			dayOf(r, i, order.length / 2 ** (r + 1)),
		),
	];
	if (profile.campus) {
		bracket.campusRounds = Math.min(profile.campus, numRounds);
	}
	return bracket;
};

// The conference tournaments not made yet, as they would be if their
// regular seasons ended now (seeds by conference record so far), on their
// own nights. None once the national tournament is made.
export const projectedConfTourneys = async (
	season: number,
	liveShown?: LiveShown,
): Promise<CollegePlayoffSeries[]> => {
	const rows = await tournamentsShown(season, liveShown);
	if (rows.some((row) => row.college.kind === "ncaa")) {
		return [];
	}
	const made = new Set(
		rows
			.filter((row) => row.college.kind === "confTourney")
			.map((row) => row.college.cid),
	);
	const cidBySid = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
	);
	const activeCids = new Set(cidBySid.values());
	const confs = (g.get("collegeConfs") ?? []).filter(
		(conf) => activeCids.has(conf.cid) && !made.has(conf.cid),
	);
	if (confs.length === 0) {
		return [];
	}
	const afterDay = (await lastCollegeGameDay(season)) ?? 0;
	const seasons = await schoolSeasonsBySid(season, liveShown);
	const ordered = await orderSchoolsByConf(season, { seeds: false, liveShown });
	const out: CollegePlayoffSeries[] = [];
	for (const conf of confs) {
		const bracket = await makeConfTourney(
			conf,
			season,
			afterDay,
			true,
			seasons,
			ordered,
		);
		if (bracket) {
			out.push(
				collegePlayoffRow(bracket, season, (sid) => cidBySid.get(sid) ?? 0),
			);
		}
	}
	return out;
};

// Nights made after some already went by (a season whose schedule was made
// before the real calendar, a late switch-on): moved on, keeping the gaps.
const latePairs = (pairs: [number, number][], afterDay: number) => {
	const shift = Math.max(0, afterDay + 1 - pairs[0]![0]);
	return pairs.map(([a, b]) => [a + shift, b + shift] as [number, number]);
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

// The at-large teams, best selection score first, and the rest (`out`), in
// order, as one sort of every school's score would have them (ties in the
// order they came). With only the field wanted, only the schools at or above
// the last at-large place's score are sorted, found from the scores alone,
// and `out` is left empty.
const bestAtLarge = (
	pairs: [number, number][],
	need: number,
	fieldOnly: boolean,
) => {
	if (fieldOnly && need < pairs.length) {
		if (need === 0) {
			return { atLarge: [], out: [] };
		}
		const sorted = Float64Array.from(pairs, (pair) => pair[1]).sort();
		const last = sorted[sorted.length - need]!;
		if (!Number.isNaN(last)) {
			return {
				atLarge: pairs
					.filter((pair) => pair[1] >= last)
					.sort((a, b) => b[1] - a[1])
					.slice(0, need)
					.map(([sid]) => sid),
				out: [],
			};
		}
	}
	const notAuto = pairs.sort((a, b) => b[1] - a[1]).map(([sid]) => sid);
	const atLarge = notAuto.slice(0, need);
	return { atLarge, out: notAuto.slice(atLarge.length) };
};

// Who's in the national field and where (`${region}-${seed}`): automatic
// bids and the best at-large teams by selection score, the lowest of each
// in the opening round, seed lines down the S-curve. Also the bubble, for the
// projected bracket (bracketology.ts): the at-large teams in order and the
// next ones out.
export const placeNational = (
	// The conference tournaments' champions.
	confChampions: number[],
	scores: Map<number, number>,
	cidBySid: Map<number, number>,
	// Only the field is wanted (`placed`), not the teams left out in order
	// (`out` comes back empty): the season simulations place a field
	// thousands of times a run (sportsbook/collegeLines.ts).
	{ fieldOnly = false }: { fieldOnly?: boolean } = {},
) => {
	const field = tourneyField();
	const score = (sid: number) => scores.get(sid) ?? -100;
	const autos = [...new Set(confChampions)]
		.slice(0, field)
		.sort((a, b) => score(b) - score(a));
	const autoSet = new Set(autos);
	// (Sorted as pairs: the sportsbook places a field thousands of times a
	// board, sportsbook/collegeLines.ts.)
	const { atLarge, out } = bestAtLarge(
		[...scores].filter(([sid]) => !autoSet.has(sid)),
		Math.max(0, field - autos.length),
		fieldOnly,
	);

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
		const costOf = (perm: number[]) => {
			let cost = 0;
			for (const [i, entry] of four.entries()) {
				const region = perm[i]!;
				for (const sid of entry.sids) {
					cost += 10 * (confsInRegion[region]!.get(cidBySid.get(sid)!) ?? 0);
				}
				cost += Math.abs(perm[i]! - preferred[i]!);
			}
			return cost;
		};
		let best = preferred;
		// (No conference mates together the curve's way: nothing beats it.)
		if (costOf(preferred) > 0) {
			let bestCost = Infinity;
			for (const perm of REGION_PERMUTATIONS) {
				const cost = costOf(perm);
				if (cost < bestCost) {
					bestCost = cost;
					best = perm;
				}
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
	return { placed, entries, autos, atLarge, openingAl, out };
};

// THE NATIONAL TOURNAMENT'S NIGHTS, as the real one has them (every game
// of 2022-2026 in ESPN's data): the round of 64 is played in pods, a
// region's 1-16 and 8-9 games one pod, 5-12 and 4-13 the next, then 6-11
// and 3-14, 7-10 and 2-15. A pod plays the Thursday or the Friday and its
// round of 32 game two nights later, half the pods each night, and every
// year one region has three of its four pods on the Thursday, one has one
// and two have two (so all four regions play both nights), a 1 seed or
// more each night. An opening round game is played the Tuesday before a
// Thursday pod, the Tuesday or the Wednesday before a Friday one (a
// Wednesday winner never plays the Thursday), half the games each night,
// the automatic bids' and the at-large teams' shared out. The regionals:
// two regions Thursday and Saturday, the other two Friday and Sunday.
const PODS_ON_FIRST_NIGHT = [3, 1, 2, 2];

// A region's pod (0-3) of a seed line.
const podOfSeed = (seed: number) => Math.floor(REGION_ORDER.indexOf(seed) / 4);

// Each region's pods' night (0 the first, Thursday; 1 the second) and its
// regionals' night, for a field with `opening[region][pod]` opening round
// places. Drawn from the season, so the projected brackets play on the
// nights the real one will.
export const drawNationalNights = (season: number, opening: number[][]) => {
	const rand = makeSeededRandom(season);
	const shuffled = <T>(items: T[]) => {
		const out = [...items];
		for (let i = out.length - 1; i > 0; i--) {
			const j = Math.floor(rand() * (i + 1));
			[out[i], out[j]] = [out[j]!, out[i]!];
		}
		return out;
	};
	const total = opening.flat().reduce((sum, n) => sum + n, 0);
	const openingFirstNight = Math.ceil(total / 2);
	let best: { pods: number[][]; cost: number } | undefined;
	for (let attempt = 0; attempt < 200; attempt++) {
		const counts = shuffled(PODS_ON_FIRST_NIGHT);
		const pods = counts.map((count) => {
			const first = new Set(shuffled([0, 1, 2, 3]).slice(0, count));
			return [0, 1, 2, 3].map((pod) => (first.has(pod) ? 0 : 1));
		});
		let openingThursday = 0;
		for (const [region, nights] of pods.entries()) {
			for (const [pod, night] of nights.entries()) {
				if (night === 0) {
					openingThursday += opening[region]?.[pod] ?? 0;
				}
			}
		}
		const oneSeedsThursday = pods.filter((nights) => nights[0] === 0).length;
		const cost =
			10 * Math.max(0, openingThursday - openingFirstNight) +
			(oneSeedsThursday === 0 || oneSeedsThursday === 4 ? 1 : 0);
		if (!best || cost < best.cost) {
			best = { pods, cost };
		}
		if (cost === 0) {
			break;
		}
	}
	const thursdayRegions = new Set(shuffled([0, 1, 2, 3]).slice(0, 2));
	return {
		pods: best!.pods,
		regions: [0, 1, 2, 3].map((region) =>
			thursdayRegions.has(region) ? 0 : 1,
		),
		rand,
	};
};

// The national tournament's bracket from where its entries were placed
// (placeNational): nothing saved, so it also draws the field as it would be
// if the season ended now (projectedNational) and the projected brackets
// (bracketology.ts).
export const bracketOfPlaced = (
	season: number,
	placed: ReadonlyMap<string, { sids: number[] }>,
	afterDay: number,
) => {
	const nights = latePairs(collegeCalendar(season).national, afterDay);
	const opening = [0, 1, 2, 3].map((region) => {
		const pods = [0, 0, 0, 0];
		for (let seed = 1; seed <= 16; seed++) {
			if ((placed.get(`${region}-${seed}`)?.sids.length ?? 0) > 1) {
				pods[podOfSeed(seed)]! += 1;
			}
		}
		return pods;
	});
	const draw = drawNationalNights(season, opening);
	const podNight = (region: number, pod: number) => draw.pods[region]![pod]!;
	const openingRound: BracketGame[] = [];
	// Each opening game's pod's night.
	const openingPodNight: number[] = [];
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
		openingPodNight.push(podNight(region, podOfSeed(seed)));
		return { ...fromGame(0, openingRound.length - 1), seed };
	};
	for (const region of REGIONS_DOWN) {
		for (let i = 0; i < 16; i += 2) {
			first.push({
				slots: [
					slotFor(region, REGION_ORDER[i]!),
					slotFor(region, REGION_ORDER[i + 1]!),
				],
				day: nights[1]![podNight(region, Math.floor(i / 4))]!,
				region,
			});
		}
	}

	// Opening games: the Thursday pods' the first night, then the Friday
	// pods' until half are, the lowest seed lines' (automatic bids) and the
	// others' shared out between the nights; the rest the second night.
	const firstNight = new Set<number>();
	openingPodNight.forEach((night, i) => {
		if (night === 0) {
			firstNight.add(i);
		}
	});
	const low = (i: number) => (openingRound[i]!.slots[0].seed ?? 0) >= 13;
	const lowTotal = openingRound.filter((_, i) => low(i)).length;
	const others = openingRound
		.map((_, i) => i)
		.filter((i) => !firstNight.has(i))
		.map((i) => ({ i, r: draw.rand() }))
		.sort((a, b) => a.r - b.r)
		.map(({ i }) => i);
	while (firstNight.size < Math.ceil(openingRound.length / 2)) {
		const lowFirst = [...firstNight].filter(low).length;
		const wantLow =
			lowTotal / 2 - lowFirst >=
			(openingRound.length - lowTotal) / 2 - (firstNight.size - lowFirst);
		const pick =
			others.find((i) => !firstNight.has(i) && low(i) === wantLow) ??
			others.find((i) => !firstNight.has(i))!;
		firstNight.add(pick);
	}
	for (const [i, game] of openingRound.entries()) {
		game.day = nights[0]![firstNight.has(i) ? 0 : 1];
	}

	// Rounds after the 64: games in bracket order, regions down the bracket
	// (until the semifinals). The round of 32 on its pod's second night, the
	// regionals on their region's.
	const later = winnersRounds(32, (round, game) => {
		const games = 32 / 2 ** round;
		const perRegion = games / 4;
		if (perRegion < 1) {
			return nights[round + 1]![0];
		}
		const region = REGIONS_DOWN[Math.floor(game / perRegion)]!;
		return nights[round + 1]![
			round === 1 ? podNight(region, game % perRegion) : draw.regions[region]!
		]!;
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

	const bracket: CollegeBracket = {
		id: "national",
		kind: "ncaa",
		name: g.get("collegeTourneyName") || "National Tournament",
		regions: collegeRegionNames(g.get("collegeTourneyNames")),
		rounds: [openingRound, first, ...later],
	};
	return bracket;
};

const drawNational = (
	season: number,
	confChampions: number[],
	scores: Map<number, number>,
	cidBySid: Map<number, number>,
	afterDay: number,
) => {
	const { placed, out } = placeNational(confChampions, scores, cidBySid);
	return { bracket: bracketOfPlaced(season, placed, afterDay), placed, out };
};

const makeNational = async (
	season: number,
	// The conference tournaments' champions.
	confChampions: number[],
	scores: Map<number, number>,
	cidBySid: Map<number, number>,
	afterDay: number,
): Promise<{ bracket: CollegeBracket; out: number[] }> => {
	const { bracket, placed, out } = drawNational(
		season,
		confChampions,
		scores,
		cidBySid,
		afterDay,
	);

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

	return { bracket, out };
};

// The national field as it would be if the season ended now, like the pros'
// playoffs page before the playoffs: each conference's champion if its
// tournament is over, else its leader in conference play (then the better
// selection score), and the at-large teams by selection score.
export const projectedNational = async (
	season: number,
	liveShown?: LiveShown,
): Promise<CollegePlayoffSeries | undefined> => {
	const inputs = await projectionInputs(season, undefined, liveShown);
	if (!inputs) {
		return undefined;
	}
	const { bracket } = drawNational(
		season,
		inputs.autoBids,
		inputs.scores,
		inputs.cidBySid,
		-1,
	);
	return collegePlayoffRow(
		bracket,
		season,
		(sid) => inputs.cidBySid.get(sid) ?? 0,
	);
};

// What a projection of the field goes on, before the field is picked: the
// selection scores (or, before any games, `preseasonScores`), and an
// automatic bid for each conference, its champion if its tournament is over,
// else its leader in conference play (then the better selection score).
export const projectionInputs = async (
	season: number,
	preseasonScores?: Map<number, number>,
	liveShown?: LiveShown,
) => {
	const rows = await tournamentsShown(season, liveShown);
	if (rows.some((row) => row.college.kind === "ncaa")) {
		return undefined;
	}
	const seasons = await schoolSeasonsBySid(season, liveShown);
	const played = [...seasons.values()].some((ss) => ss.won + ss.lost > 0);
	if (!played && !preseasonScores) {
		return undefined;
	}
	const scores = played
		? await selectionScores(season, liveShown)
		: preseasonScores!;
	const cidBySid = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
	);
	const champions = new Map<number, number>();
	for (const row of rows) {
		if (
			row.college.kind === "confTourney" &&
			row.college.champion !== undefined
		) {
			champions.set(row.college.cid!, sidOfTid(row.college.champion));
		}
	}
	const confPct = (sid: number) => {
		const ss = seasons.get(sid);
		return ss ? winPct(ss.wonConf ?? 0, ss.lostConf ?? 0) : 0;
	};
	const leaders = new Map<number, number>();
	for (const [sid, cid] of cidBySid) {
		if (champions.has(cid) || !seasons.has(sid)) {
			continue;
		}
		const best = leaders.get(cid);
		if (
			best === undefined ||
			confPct(sid) > confPct(best) ||
			(confPct(sid) === confPct(best) &&
				(scores.get(sid) ?? -100) > (scores.get(best) ?? -100))
		) {
			leaders.set(cid, sid);
		}
	}
	return {
		autoBids: [...champions.values(), ...leaders.values()],
		scores,
		cidBySid,
	};
};

// THE SECOND TOURNAMENT

// Its field this season: the setting's, where the 24-team format (2027-)
// is the 32 of its day in the seasons before.
export const secondField = (season: number = g.get("season")) => {
	const teams = g.get("collegeSecondTourneyField");
	const field = SECOND_FIELDS.includes(teams) ? teams : 24;
	return field === 24 && season < SECOND_24_FROM ? 32 : field;
};

const SECOND_EXEMPT_CONFS = 10;
// Conferences with a second exempt bid (by their real-world key).
const SECOND_TWO_EXEMPT = new Set(["ACC", "SEC"]);
// Rank on the composite a regular season champion needs for its bid.
const SECOND_CHAMPION_RANK = 125;

// THE 24-TEAM FIELD, as the real one is picked from 2026-27 (NCAA,
// 2026-10-01):
// - the first four left out of the national field: in, the No. 1 seeds
// - an exempt bid for each of the top 10 conferences by the efficiency
//   ratings (its schools' average), to its best team left, and a second
//   one for the ACC and SEC
// - each regular season champion left (its conference tournament's top
//   seed) that ranks 125th or better on the composite
// - the rest at large.
// The composite, as the real one averages BPI, KenPom, NET and the rest:
// the average of a school's rank by selection score (power rating and
// record) and by efficiency margin. Seeds: the four first, then the
// composite. The exempt teams are guaranteed a home game (hosts).
export const pickSecond24 = ({
	firstOut,
	inNational,
	scores,
	em,
	cidBySid,
	confKeyOf,
	regularChampions,
	field = 24,
}: {
	firstOut: number[];
	inNational: Set<number>;
	scores: Map<number, number>;
	// Efficiency margin by sid (none before any game: scores alone).
	em: Map<number, number>;
	cidBySid: Map<number, number>;
	confKeyOf: (cid: number) => string | undefined;
	regularChampions: number[];
	field?: number;
}) => {
	const all = [...scores.keys()];
	const rankBy = (value: (sid: number) => number) => {
		const ranks = new Map<number, number>();
		[...all]
			.sort((a, b) => value(b) - value(a))
			.forEach((sid, i) => ranks.set(sid, i + 1));
		return ranks;
	};
	const score = (sid: number) => scores.get(sid) ?? -100;
	const byScore = rankBy(score);
	const byEm = em.size > 0 ? rankBy((sid) => em.get(sid) ?? -100) : byScore;
	const composite = new Map(
		all.map((sid) => [sid, (byScore.get(sid)! + byEm.get(sid)!) / 2]),
	);
	const better = (a: number, b: number) =>
		composite.get(a)! - composite.get(b)! || score(b) - score(a);
	const left = all.filter((sid) => !inNational.has(sid)).sort(better);

	const picked = new Set<number>(
		firstOut.filter((sid) => !inNational.has(sid)).slice(0, 4),
	);
	const top = picked.size;

	// The conferences by their schools' average rating.
	const ratingOf = (sid: number) => (em.size > 0 ? em.get(sid) : score(sid));
	const confSum = new Map<number, { sum: number; n: number }>();
	for (const sid of all) {
		const cid = cidBySid.get(sid);
		const rating = ratingOf(sid);
		if (cid === undefined || rating === undefined) {
			continue;
		}
		const c = confSum.get(cid) ?? { sum: 0, n: 0 };
		c.sum += rating;
		c.n += 1;
		confSum.set(cid, c);
	}
	const topConfs = [...confSum]
		.sort((a, b) => b[1].sum / b[1].n - a[1].sum / a[1].n)
		.slice(0, SECOND_EXEMPT_CONFS)
		.map(([cid]) => cid);
	const hosts: number[] = [];
	for (const cid of topConfs) {
		const bids = SECOND_TWO_EXEMPT.has(confKeyOf(cid) ?? "") ? 2 : 1;
		const best = left
			.filter((sid) => cidBySid.get(sid) === cid && !picked.has(sid))
			.slice(0, bids);
		for (const sid of best) {
			picked.add(sid);
			hosts.push(sid);
		}
	}

	const champions = regularChampions
		.filter(
			(sid) =>
				!inNational.has(sid) &&
				!picked.has(sid) &&
				(composite.get(sid) ?? Infinity) <= SECOND_CHAMPION_RANK,
		)
		.sort(better);
	for (const sid of champions) {
		if (picked.size < field) {
			picked.add(sid);
		}
	}
	for (const sid of left) {
		if (picked.size >= field) {
			break;
		}
		picked.add(sid);
	}

	const firstFour = [...picked].slice(0, top);
	const rest = [...picked].slice(top).sort(better);
	return { teams: [...firstFour, ...rest].slice(0, field), hosts };
};

const makeSecond = async (
	season: number,
	national: CollegeBracket,
	firstOut: number[],
	scores: Map<number, number>,
	cidBySid: Map<number, number>,
	afterDay: number,
): Promise<CollegeBracket | undefined> => {
	const field = secondField(season);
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
	const seasons = await schoolSeasonsBySid(season);
	let teams: number[];
	let hosts: number[] = [];
	if (field === 24) {
		const em = new Map<number, number>();
		for (const [tid, r] of (await collegeEfficiency(season)).ratings) {
			if (r.gp > 0) {
				em.set(sidOfTid(tid), r.o - r.d);
			}
		}
		const confs = g.get("collegeConfs") ?? [];
		({ teams, hosts } = pickSecond24({
			firstOut,
			inNational,
			scores,
			em,
			cidBySid,
			confKeyOf: (cid) => {
				const conf = confs.find((c) => c.cid === cid);
				return conf?.key ?? builtInConfKey(cid);
			},
			regularChampions: [...seasons.values()]
				.filter((ss) => ss.confSeed === 1)
				.map((ss) => sidOfTid(ss.tid)),
		}));
	} else {
		teams = [...scores.keys()]
			.filter((sid) => !inNational.has(sid))
			.sort((a, b) => (scores.get(b) ?? 0) - (scores.get(a) ?? 0))
			.slice(0, field);
	}
	if (teams.length < field) {
		return;
	}
	// A bracket of the next power of two (24: seeds 1-8 wait a round for
	// the winners of 9-24, as a pro bracket's byes). (A 16-team field
	// starts with the second round.)
	const size = 2 ** Math.ceil(Math.log2(field));
	const numRounds = Math.log2(size);
	const all = collegeCalendar(season).second;
	const nights = latePairs(all.slice(all.length - numRounds), afterDay);
	const order = bracketOrder(size);
	const slot = (seed: number): BracketSlot =>
		seed <= field ? { sid: teams[seed - 1], seed } : {};
	const first: BracketGame[] = [];
	for (let i = 0; i < size; i += 2) {
		first.push({
			slots: [slot(order[i]!), slot(order[i + 1]!)],
			day: nights[0]![i < size / 2 ? 0 : 1],
		});
	}
	const byes = size - field;
	for (const [i, sid] of teams.entries()) {
		const ss = seasons.get(sid);
		if (ss) {
			ss.secondSeed = i + 1;
			// (Through the first round on a bye, as a pro team's bye.)
			ss.secondRoundsWon = i < byes ? 1 : 0;
			await putSchoolSeason(ss);
		}
	}
	const bracket: CollegeBracket = {
		id: "second",
		kind: "nit",
		name: g.get("collegeSecondTourneyName") || "Invitational",
		rounds: [
			first,
			...winnersRounds(size / 2, (round, game) => {
				const games = size / 2 ** (round + 1);
				return nights[round]![game < games / 2 ? 0 : 1];
			}),
		],
		// The 24-team format: every round but the final on campus.
		campusRounds: field === 24 ? numRounds - 1 : numRounds - 2,
	};
	if (hosts.length > 0) {
		bracket.hosts = hosts;
	}
	return bracket;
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

// The champion's best player over the tournament's games, and his numbers
// a game there.
const pickMvp = async (row: CollegePlayoffSeries, championTid: number) => {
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
	for (const round of row.series) {
		for (const matchup of round) {
			for (const gid of matchup.gids ?? []) {
				const played = await getCollegeGame(gid);
				const team = played?.teams.find((t) => t.tid === championTid);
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

const awardName = (info: CollegePlayoffInfo) =>
	info.kind === "ncaa"
		? `${info.name} Most Outstanding Player`
		: `${info.name} MVP`;

const finishTournament = async (row: CollegePlayoffSeries) => {
	const info = row.college;
	const season = info.season;
	const championTid = info.champion!;
	const champion = sidOfTid(championTid);
	const ss = await schoolSeasonNow(champion, season);
	if (ss && (info.kind === "confTourney" || info.kind === "event")) {
		if (info.kind === "confTourney") {
			ss.confTourneyWon = true;
		} else {
			ss.eventWon = info.name;
		}
		await putSchoolSeason(ss);
	}
	const best = await pickMvp(row, championTid);
	if (!best) {
		return;
	}
	info.mvp = { pid: best.pid, name: best.name, tid: championTid };
	const p = await idb.cache.players.get(best.pid);
	if (p) {
		p.awards.push({ season, type: awardName(info) });
		await idb.cache.players.put(p);
		// (The news, as the pros' Finals MVP.)
		await logAward(p, champion, awardName(info), {
			score: info.kind === "ncaa" ? 20 : info.kind === "event" ? 0 : 10,
		});
	}
	// The national tournament's MOP and each conference tournament's MVP go
	// on the season summary.
	if (
		info.kind === "ncaa" ||
		(info.kind === "confTourney" && info.cid !== undefined)
	) {
		const gp = Math.max(1, best.gp);
		await addCollegeMop(
			season,
			{
				pid: best.pid,
				sid: champion,
				score: best.total,
				pts: best.pts / gp,
				trb: best.trb / gp,
				ast: best.ast / gp,
			},
			info.kind === "ncaa" ? undefined : info.cid,
		);
	}
};

const recordWin = async (
	kind: CollegePlayoffInfo["kind"],
	round: number,
	sid: number,
	season: number,
) => {
	if (kind === "event") {
		return;
	}
	const ss = await schoolSeasonNow(sid, season);
	if (!ss) {
		return;
	}
	if (kind === "ncaa" && round === 0) {
		ss.tourneyOpening = "won";
	} else if (kind === "nit") {
		ss.secondRoundsWon = (ss.secondRoundsWon ?? 0) + 1;
	} else if (kind === "confTourney") {
		ss.confTourneyRoundsWon += 1;
	} else {
		ss.playoffRoundsWon = Math.max(0, ss.playoffRoundsWon) + 1;
	}
	await putSchoolSeason(ss);
};

// PLAYING THE TOURNAMENTS FROM THEIR ROWS, with the pros' own playoff code
// (season/playoffBracket.ts, as newSchedulePlayoffsDay and
// updatePlayoffSeries use it): a game's result goes into its matchup
// (addGameToSeries), the next round is made once the round before it is
// over (getNextRoundMatchups: winners of games 2i and 2i+1 meet, the better
// seed first; setNextRound), and a matchup whose teams are known is
// scheduled. Every round is one game. The national tournament's round of 64
// is made with the field, a place still waiting on its opening game marked
// pendingPlayIn until that game's winner is put in it (placePlayInWinner), as
// the pros' play-in. What's the college's own: the nights (the real
// calendar's), the sites, early-season events' placing games, and the
// school season rows' rounds won.

type Matchup = PlayoffSeries["series"][number][number];

const GAMES_TO_WIN = 1;

const decided = (m: Matchup) => !seriesIsNotOver(m.home, m.away, GAMES_TO_WIN);

// Who got through a matchup once it's decided: the team with the win, or
// the only team (a bye).
const winnerOf = (m: Matchup): PlayoffSeriesTeam | undefined =>
	decided(m) ? seriesWinner(m, GAMES_TO_WIN) : undefined;

const loserOf = (m: Matchup): PlayoffSeriesTeam | undefined =>
	m.away && decided(m)
		? getPlayInWinnerLoser({ home: m.home, away: m.away }).loser
		: undefined;

// Nobody: a place in a ladder bracket below a top seed's bye.
const nobody = (t: PlayoffSeriesTeam) => t.tid < 0 && !t.pendingPlayIn;

// The next round's matchups, from the teams through this one in bracket
// order: as the pros' (getNextRoundMatchups, no reseeding), except that a
// place nobody fills lets the other team through (a bye). The national
// tournament's four regions are its "conferences": from the semifinals on,
// teams from different regions meet, the better seed first (a tie, the
// upper half of the bracket's).
export const nextMatchups = async (
	through: PlayoffSeriesTeam[],
	regions: boolean,
): Promise<Matchup[]> => {
	const pairs = chunk(through, 2) as [PlayoffSeriesTeam, PlayoffSeriesTeam][];
	const playing = pairs.filter(([a, b]) => !nobody(a) && !nobody(b)).flat();
	const made = await getNextRoundMatchups({
		orderAcrossConfs: (teams) => teams.toSorted((a, b) => a.seed - b.seed),
		playoffsByConf: regions ? REGIONS_DOWN.length : false,
		reseed: false,
		teamsWon: playing,
	});
	let k = 0;
	return pairs.map(([a, b]) =>
		nobody(b) ? { home: a } : nobody(a) ? { home: b } : made[k++]!,
	);
};

// The teams through a round's matchups, in order (copies, as the pros').
const throughOf = (
	games: Matchup[],
	which: (m: Matchup) => PlayoffSeriesTeam | undefined,
) => games.map((m) => helpers.deepCopy(which(m)!));

// An event's next round, every game (championship games, then placing
// games): round r's games come in groups that each decide a range of
// places, the best first; in a group, the winners of games 2i and 2i+1 meet
// for the top half of its places and the losers for the bottom half.
const eventRound = async (games: Matchup[], groupSize: number) => {
	const out: Matchup[] = [];
	for (let k = 0; k < games.length; k += groupSize) {
		const group = games.slice(k, k + groupSize);
		out.push(
			...(await nextMatchups(throughOf(group, winnerOf), false)),
			...(await nextMatchups(throughOf(group, loserOf), false)),
		);
	}
	return out;
};

// The day a matchup is played: its round's nights (the national
// tournament's drawn per matchup, else the first for the first half of the
// bracket), or for a row made before them the old days.
const matchupDay = (row: CollegePlayoffSeries, round: number, i: number) => {
	const { kind, nights } = row.college;
	const numRounds = row.series.length;
	const half = (index: number, games: number) => (index < games / 2 ? 0 : 1);
	const pair = (r: number) =>
		nights?.[r] ??
		(kind === "ncaa"
			? LEGACY_NATIONAL_DAYS[r]!
			: kind === "nit"
				? ([
						LEGACY_SECOND_DAYS[LEGACY_SECOND_DAYS.length - numRounds + r]!,
						LEGACY_SECOND_DAYS[LEGACY_SECOND_DAYS.length - numRounds + r]!,
					] as const)
				: kind === "confTourney"
					? ([
							LEGACY_CONF_FINAL_DAY - (numRounds - 1 - r),
							LEGACY_CONF_FINAL_DAY - (numRounds - 1 - r),
						] as const)
					: ([
							(row.college.firstDay ?? LEGACY_EVENT_FIRST_DAY) + r,
							(row.college.firstDay ?? LEGACY_EVENT_FIRST_DAY) + r,
						] as const));
	const night = row.college.gameNights?.[round]?.[i];
	if (night !== undefined) {
		return pair(round)[night === 1 ? 1 : 0];
	}
	if (kind === "ncaa" && round === 0) {
		// Opening games: the first half (bracket order) the first day.
		const opening = row.series[0]!.filter((m) => m.away);
		const index = opening.indexOf(row.series[0]![i]!);
		return pair(0)[half(index, opening.length)];
	}
	return pair(round)[half(i, row.series[round]!.length)];
};

// EARLY-SEASON EVENT NIGHTS STILL TO BE DRAWN: each school in an event
// plays every round (the winners on, the others in the placing games), but
// a round's games are only made once the one before is over. Until then a
// school's schedule shows those nights against an opponent to be decided,
// as real ones do.
export const eventNightsToCome = async (season: number) => {
	const out = new Map<number, { day: number; name: string }[]>();
	for (const row of await getCollegeSeasonTournaments(season)) {
		const info = row.college;
		if (info.kind !== "event" || info.champion !== undefined) {
			continue;
		}
		const tids = new Set<number>();
		for (const m of [...row.series[0]!, ...(info.placing?.[0] ?? [])]) {
			tids.add(m.home.tid);
			if (m.away) {
				tids.add(m.away.tid);
			}
		}
		for (let r = 1; r < row.series.length; r++) {
			const drawn = new Set<number>();
			for (const m of [...row.series[r]!, ...(info.placing?.[r] ?? [])]) {
				drawn.add(m.home.tid);
				if (m.away) {
					drawn.add(m.away.tid);
				}
			}
			const day = matchupDay(row, r, 0);
			for (const tid of tids) {
				if (!drawn.has(tid)) {
					const list = out.get(tid) ?? [];
					list.push({ day, name: info.name });
					out.set(tid, list);
				}
			}
		}
	}
	return out;
};

const GAME_KIND = {
	event: "event",
	confTourney: "confTourney",
	ncaa: "ncaa",
	nit: "nit",
} as const;

// The next game id for a game made once its teams are known: after the
// regular season's, and after every one these rows have made.
const nextGidAfter = (rows: CollegePlayoffSeries[], season: number) => {
	let gid = firstGidAfterSchedule(season);
	for (const row of rows) {
		for (const rounds of [row.series, row.college.placing ?? []]) {
			for (const round of rounds) {
				for (const m of round) {
					for (const x of m.gids ?? []) {
						gid = Math.max(gid, x + 1);
					}
				}
			}
		}
	}
	return gid;
};

// Moves a tournament on as far as the results allow and schedules the
// games whose teams are now known.
const advanceRow = async (
	row: CollegePlayoffSeries,
	gidCounter: { next: number },
) => {
	const info = row.college;
	const season = info.season;
	let scheduled = false;
	let changed = false;
	const numRounds = row.series.length;
	if (info.kind === "event") {
		info.placing ??= row.series.map(() => []);
	}
	const placing = info.placing;

	// Results.
	const takeResult = async (m: Matchup, round: number, counts: boolean) => {
		if (!m.away || decided(m) || !m.gids || m.gids.length === 0) {
			return;
		}
		const played = await getCollegeGame(m.gids[0]!);
		if (!played) {
			return;
		}
		addGameToSeries(m, { gid: played.gid, teams: played.teams });
		if (counts) {
			await recordWin(info.kind, round, sidOfTid(winnerOf(m)!.tid), season);
		}
		changed = true;
	};

	for (let r = 0; r < numRounds; r++) {
		for (const m of row.series[r]!) {
			await takeResult(m, r, true);
		}
		for (const m of placing?.[r] ?? []) {
			await takeResult(m, r, false);
		}

		// The national round of 64: places waiting on an opening game.
		if (info.kind === "ncaa" && r === 1) {
			const entries = row.series[0]!;
			for (const [k, m] of row.series[1]!.entries()) {
				if (!m.away?.pendingPlayIn) {
					continue;
				}
				const fed = [entries[2 * k], entries[2 * k + 1]];
				const source = fed.find(
					(e) => e && e.home.tid !== m.home.tid && e.away?.tid !== m.home.tid,
				);
				const winner = source ? winnerOf(source) : undefined;
				if (winner) {
					// Into the place it played for, keeping the place's seed.
					placePlayInWinner([m], m.away.tid, winner);
					changed = true;
				}
			}
		}

		// The next round, once this one is over.
		const next = row.series[r + 1];
		if (
			next !== undefined &&
			next.length === 0 &&
			row.series[r]!.length > 0 &&
			row.series[r]!.every(decided) &&
			(placing?.[r] ?? []).every(decided)
		) {
			if (info.kind === "event") {
				const all = [...row.series[r]!, ...(placing?.[r] ?? [])];
				const groupSize = 2 ** (numRounds - 1 - r);
				const made = await eventRound(all, groupSize);
				setNextRound(row.series, r, made.slice(0, groupSize / 2));
				setNextRound(placing!, r, made.slice(groupSize / 2));
			} else {
				setNextRound(
					row.series,
					r,
					await nextMatchups(
						throughOf(row.series[r]!, winnerOf),
						info.kind === "ncaa",
					),
				);
			}
			changed = true;
		}

		// Games whose teams are known.
		for (const [rounds, list] of [
			[row.series, row.series[r]!],
			[placing, placing?.[r] ?? []],
		] as const) {
			for (const m of list) {
				if (
					!m.away ||
					m.away.pendingPlayIn ||
					m.home.pendingPlayIn ||
					decided(m) ||
					(m.gids && m.gids.length > 0)
				) {
					continue;
				}
				const a = m.home;
				const b = m.away;
				let aHome = a.seed === b.seed ? Math.random() < 0.5 : a.seed < b.seed;
				// The better seed hosts the early rounds of the second
				// tournament (until the semifinals, from 2027 the final) and
				// of some conference tournaments.
				const atHome =
					r < (info.campusRounds ?? (info.kind === "nit" ? numRounds - 2 : 0));
				// An exempt team hosts its first round game (unless both are).
				if (atHome && r === 0 && info.hosts) {
					const aHosts = info.hosts.includes(a.tid);
					if (aHosts !== info.hosts.includes(b.tid)) {
						aHome = aHosts;
					}
				}
				// (Placing games are played the same day as their round's
				// championship games.)
				const day = matchupDay(
					row,
					r,
					rounds === row.series ? list.indexOf(m) : 0,
				);
				const scheduleGame: CollegeScheduleGame = {
					gid: gidCounter.next++,
					day,
					homeTid: aHome ? a.tid : b.tid,
					awayTid: aHome ? b.tid : a.tid,
					kind: GAME_KIND[info.kind],
					neutralSite: atHome ? undefined : true,
				};
				// Where it's played, and who came (sites.ts).
				if (!atHome) {
					const site = await tournamentSite(
						row,
						r,
						rounds === row.series ? list.indexOf(m) : 0,
						scheduleGame,
					);
					if (site) {
						scheduleGame.site = site;
					}
				}
				m.gids = [scheduleGame.gid];
				await idb.cache.schedule.put(scheduleGame);
				scheduled = true;
				changed = true;
			}
		}
	}

	const currentRound = Math.max(
		0,
		row.series.findLastIndex((round) => round.length > 0),
	);
	if (currentRound !== row.currentRound) {
		row.currentRound = currentRound;
		changed = true;
	}

	const final = row.series.at(-1)?.[0];
	if (info.champion === undefined && final && decided(final)) {
		info.champion = winnerOf(final)!.tid;
		await finishTournament(row);
		changed = true;
	}
	return { scheduled, changed };
};

// The season's tournaments as rows, from the brackets just drawn up.
const putNewTournaments = async (
	brackets: CollegeBracket[],
	season: number,
) => {
	const cids = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
	);
	const rows = brackets.map((bracket) =>
		collegePlayoffRow(bracket, season, (sid) => cids.get(sid) ?? 0),
	);
	for (const row of rows) {
		await idb.cache.playoffSeries.put(row);
	}
	return rows;
};

// A new college season's early-season events (makeEvents), in place of
// any tournaments the season had (the schedule made again).
export const startCollegeTournaments = async (
	brackets: CollegeBracket[],
	season: number,
) => {
	for (const row of await getCollegeSeasonTournaments(season)) {
		await idb.cache.playoffSeries.delete(row.season);
	}
	await putNewTournaments(brackets, season);
};

// Conferences still in their regular season (a school of theirs with a
// regular season game left), and whether an early-season event is on.
const confsStillPlaying = async (rows: CollegePlayoffSeries[]) => {
	const cidBySid = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.cid]),
	);
	const busy = new Set<number>();
	const eventsOn = rows.some(
		(row) => row.college.kind === "event" && row.college.champion === undefined,
	);
	for (const game of await idb.cache.collegeSchedule()) {
		if (game.kind === "reg" || game.kind === "conf" || game.kind === "event") {
			for (const tid of [game.homeTid, game.awayTid]) {
				const cid = cidBySid.get(sidOfTid(tid));
				if (cid !== undefined) {
					busy.add(cid);
				}
			}
		}
	}
	return { cidBySid, busy, eventsOn };
};

// After each college night (`today`, the night just played): tournaments
// move on, each conference's tournament is made once its regular season is
// over, the season's awards come out once every regular season game is
// played, and the national and second tournaments are made once every
// conference has its champion.
export const advancePostseason = async (today?: number) => {
	const season = g.get("season");
	const rows = await getCollegeSeasonTournaments(season);
	const gidCounter = { next: nextGidAfter(rows, season) };
	const wasDone =
		rows.find((row) => row.college.kind === "ncaa")?.college.champion !==
		undefined;
	let scheduled = false;

	const advanceAll = async (list: CollegePlayoffSeries[]) => {
		for (const row of list) {
			const out = await advanceRow(row, gidCounter);
			scheduled ||= out.scheduled;
			if (out.changed) {
				// (Unchanged rows aren't written again, so a league mate isn't
				// sent all of them every day.)
				await idb.cache.playoffSeries.put(row);
			}
		}
	};
	await advanceAll(rows);

	let scores: Map<number, number> | undefined;
	const getScores = async () => (scores ??= await selectionScores(season));
	// The last night played (tournaments made late start after it).
	let afterDay: number | undefined = today;
	const getAfterDay = async () =>
		(afterDay ??= (await lastCollegeGameDay(season)) ?? 0);

	const hasNational = rows.some((row) => row.college.kind === "ncaa");
	const { cidBySid, busy, eventsOn } = await confsStillPlaying(rows);
	const activeCids = new Set(cidBySid.values());
	const confs = (g.get("collegeConfs") ?? []).filter((conf) =>
		activeCids.has(conf.cid),
	);
	const confRows = rows.filter((row) => row.college.kind === "confTourney");
	const made = new Set(confRows.map((row) => row.college.cid));
	if (!eventsOn && !hasNational) {
		if (busy.size === 0) {
			// The season's awards, as the real ones come out before the
			// national tournament (awards.ts; once a season).
			await doCollegeAwards(season);
		}
		const brackets: CollegeBracket[] = [];
		let ordered: Awaited<ReturnType<typeof orderSchoolsByConf>> | undefined;
		for (const conf of confs) {
			if (made.has(conf.cid) || busy.has(conf.cid)) {
				continue;
			}
			ordered ??= await orderSchoolsByConf(season, { seeds: false });
			const bracket = await makeConfTourney(
				conf,
				season,
				await getAfterDay(),
				false,
				undefined,
				ordered,
			);
			if (bracket) {
				brackets.push(bracket);
				made.add(conf.cid);
			}
		}
		if (brackets.length > 0) {
			const newRows = await putNewTournaments(brackets, season);
			rows.push(...newRows);
			confRows.push(...newRows);
			await advanceAll(newRows);
		}
	}
	if (
		!hasNational &&
		confs.length > 0 &&
		confs.every((conf) => made.has(conf.cid)) &&
		confRows.every((row) => row.college.champion !== undefined)
	) {
		const lastFinal = Math.max(
			await getAfterDay(),
			...confRows.map(
				(row) => row.college.nights?.at(-1)?.[1] ?? LEGACY_CONF_FINAL_DAY,
			),
		);
		const { bracket: national, out } = await makeNational(
			season,
			confRows.map((row) => sidOfTid(row.college.champion!)),
			await getScores(),
			cidBySid,
			lastFinal,
		);
		const brackets = [national];
		const second = await makeSecond(
			season,
			national,
			out,
			await getScores(),
			cidBySid,
			lastFinal,
		);
		if (second) {
			brackets.push(second);
		}
		const newRows = await putNewTournaments(brackets, season);
		rows.push(...newRows);
		await advanceAll(newRows);
	}

	const national = rows.find((row) => row.college.kind === "ncaa");
	if (national?.college.champion !== undefined && !wasDone) {
		// The final poll, after the title game, as real voters do.
		await finalPoll(
			national.college.nights?.at(-1)?.[0] ?? LEGACY_NATIONAL_DAYS.at(-1)![0],
			sidOfTid(national.college.champion),
		);
	}
	return scheduled;
};

// A season's tournaments called what this league calls them now (a School
// Info file just put on): the national and second tournaments, the
// national's regions, each conference's tournament, and the early-season
// events - a file's events in its order, 8-school and 4-school ones apart
// (the first of each size got the best schools, as a file's first event
// does). Awards already given keep the name they were given under.
export const renameSeasonTournaments = async (season: number) => {
	const names = g.get("collegeTourneyNames");
	const confs = g.get("collegeConfs") ?? [];
	const fileEvents = names?.events ?? [];
	const eventRows = (await getCollegeSeasonTournaments(season))
		.filter((row) => row.college.kind === "event")
		.sort((a, b) => a.season - b.season);
	const eventName = new Map<CollegePlayoffSeries, string>();
	// (Events already made from the file keep their names.)
	const taken = new Set(eventRows.map((row) => row.college.name));
	for (const size of [4, 8]) {
		const named = fileEvents.filter(
			(e) => e.size === size && !taken.has(e.name),
		);
		const rows = eventRows.filter(
			(row) =>
				(row.series[0]?.length ?? 0) * 2 === size &&
				!fileEvents.some((e) => e.name === row.college.name),
		);
		for (const [i, row] of rows.entries()) {
			if (named[i]) {
				eventName.set(row, named[i].name);
			}
		}
	}
	for (const row of await getCollegeSeasonTournaments(season)) {
		const info = row.college;
		const before = JSON.stringify([info.name, info.regions]);
		if (info.kind === "ncaa") {
			info.name = g.get("collegeTourneyName") || info.name;
			info.regions = collegeRegionNames(names);
		} else if (info.kind === "nit") {
			info.name = g.get("collegeSecondTourneyName") || info.name;
		} else if (info.kind === "confTourney") {
			const conf = confs.find((c) => c.cid === info.cid);
			if (conf) {
				info.name = confTourneyName(conf);
			}
		} else {
			info.name = eventName.get(row) ?? info.name;
		}
		if (JSON.stringify([info.name, info.regions]) !== before) {
			await idb.cache.playoffSeries.put(row);
		}
	}
};
