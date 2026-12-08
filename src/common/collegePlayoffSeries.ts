import { schoolTid, sidOfTid } from "./college.ts";
import type {
	BracketGame,
	BracketSlot,
	CollegeBracket,
	CollegeGame,
	CollegePostseason,
	SchoolSeason,
} from "./collegeTypes.ts";
import type {
	CollegePlayoffInfo,
	PlayoffSeries,
	PlayoffSeriesTeam,
} from "./types.ts";
import type { LeagueUrlParts } from "../ui/router/types.ts";

// THE COLLEGE LEVEL'S TOURNAMENTS are kept as the pros' playoffs are: rows of
// the playoffSeries store (since 12-05, league database version 98), in the
// pros' shape (series[round] = matchups, a round filled once the one before
// it is over, a matchup of one game: won 1 or 0, its points, its gid). One
// row a tournament: the national tournament, the second one, each
// conference's, each early-season event. Keyed apart from the pros' seasons
// (collegePlayoffKey), and `college` says which tournament a row is.
//
// The national tournament always has 7 rounds, as head-to-head counts them
// (collegeHeadToHead.ts): round 0 is the opening round as the pros lay out
// byes, 64 entries in bracket order, one a school going straight into the
// round of 64 or an opening game; round 1 is the round of 64, a slot still
// waiting on its opening game marked pendingPlayIn as the pros' play-in is.
// An event's row is its championship bracket (its placing games aren't).

export const COLLEGE_PLAYOFF_SERIES_OFFSET = 1_000_000_000;
const PER_SEASON = 10_000;
const NATIONAL_SLOT = 0;
const SECOND_SLOT = 1;
const CONF_SLOT = 100;
const EVENT_SLOT = 1000;

export const collegePlayoffKey = (season: number, slot: number) =>
	COLLEGE_PLAYOFF_SERIES_OFFSET + season * PER_SEASON + slot;
export const collegePlayoffKeyRange = (season: number) =>
	[
		collegePlayoffKey(season, 0),
		collegePlayoffKey(season, PER_SEASON - 1),
	] as const;
export const isCollegePlayoffRow = (row: { season: number }) =>
	row.season >= COLLEGE_PLAYOFF_SERIES_OFFSET;

// Where a tournament goes in its season's keys. Events by their place in the
// season's list ("event-3").
export const collegePlayoffSlot = (
	bracket: Pick<CollegeBracket, "id" | "kind" | "cid">,
) => {
	if (bracket.kind === "ncaa") {
		return NATIONAL_SLOT;
	}
	if (bracket.kind === "nit") {
		return SECOND_SLOT;
	}
	if (bracket.kind === "confTourney") {
		return CONF_SLOT + (bracket.cid ?? 0);
	}
	return EVENT_SLOT + (Number(bracket.id.split("-")[1]) || 0);
};

// An early-season event's place in its season's list (its row's slot).
export const collegeEventSlot = (row: { season: number }) =>
	((row.season - COLLEGE_PLAYOFF_SERIES_OFFSET) % PER_SEASON) - EVENT_SLOT;

export type CollegePlayoffSeries = PlayoffSeries & {
	college: CollegePlayoffInfo;
};

// EACH TOURNAMENT'S OWN PAGE: /playoffs/<season>/college is the national
// tournament's, /playoffs/<season>/college/<page> the others' (the second
// tournament "invitational", a conference's "conf_<cid>", an early-season
// event "event_<n>"). "conf" and "event" alone are the conference
// tournaments' and the events' pages, opened on yours.
export type CollegeTourneyPage =
	// (edition: a projected bracket's, before the field is picked.)
	| { kind: "national"; edition?: number }
	| { kind: "second" }
	| { kind: "conf" | "event"; id?: number };

// A conference's tournament's id on its page is the cid, an event's its
// place in the season's events.
export const collegeTourneyIdOfRow = (
	row: Pick<CollegePlayoffSeries, "season" | "college">,
) =>
	row.college.kind === "confTourney"
		? (row.college.cid ?? 0)
		: row.season - collegePlayoffKey(row.college.season, EVENT_SLOT);

export const collegeTourneyPageOfRow = (
	row: Pick<CollegePlayoffSeries, "season" | "college">,
): string | undefined => {
	const { kind } = row.college;
	if (kind === "ncaa") {
		return undefined;
	}
	if (kind === "nit") {
		return "invitational";
	}
	return `${kind === "confTourney" ? "conf" : "event"}_${collegeTourneyIdOfRow(row)}`;
};

export const parseCollegeTourneyPage = (
	page: string | undefined,
): CollegeTourneyPage => {
	if (page === "invitational") {
		return { kind: "second" };
	}
	const projection = /^projection_(\d+)$/.exec(page ?? "");
	if (projection) {
		return { kind: "national", edition: Number(projection[1]) };
	}
	const match = /^(conf|event)(?:_(\d+))?$/.exec(page ?? "");
	if (match) {
		const kind = match[1] as "conf" | "event";
		return match[2] !== undefined ? { kind, id: Number(match[2]) } : { kind };
	}
	return { kind: "national" };
};

export const collegeTourneyUrlParts = (
	season: number | "current",
	page: string | undefined,
) =>
	(page
		? ["playoffs", season, "college", page]
		: ["playoffs", season, "college"]) as LeagueUrlParts;

// The national tournament's regions, and how its bracket is laid out.
export const REGION_NAMES = ["East", "West", "South", "Midwest"];
// A region's 16 seeds in bracket order: 1 v 16, 8 v 9, ...
export const REGION_ORDER = [
	1, 16, 8, 9, 5, 12, 4, 13, 6, 11, 3, 14, 7, 10, 2, 15,
];
// Regions down the bracket: the 1 and 4 overall seeds' regions meet in one
// semifinal, the 2 and 3 in the other.
export const REGIONS_DOWN = [0, 3, 1, 2];

// Seeds of a bracket of `size` (a power of two) in order: 1 v size, ...
export const bracketOrder = (size: number) => {
	let order = [1];
	while (order.length < size) {
		const m = order.length * 2;
		order = order.flatMap((s) => [s, m + 1 - s]);
	}
	return order;
};

// Nobody: an empty slot, or the winner of a game between nobodies (a
// ladder bracket's top seeds sit out its first rounds,
// collegeLevel/postseason.ts).
export const isEmptyIn = (
	bracket: Pick<CollegeBracket, "rounds">,
	slot: BracketSlot,
): boolean => {
	if (slot.sid !== undefined) {
		return false;
	}
	if (!slot.from) {
		return true;
	}
	const source = bracket.rounds[slot.from.round]?.[slot.from.game];
	return (
		!source ||
		(isEmptyIn(bracket, source.slots[0]) && isEmptyIn(bracket, source.slots[1]))
	);
};

// A bracket as the college level plays it (postseason.ts, or put back
// together from season rows below) as a playoffSeries row.
export const collegePlayoffRow = (
	bracket: CollegeBracket,
	season: number,
	cidOf: (sid: number) => number,
): CollegePlayoffSeries => {
	const team = (
		slot: BracketSlot,
		game: BracketGame,
		index: number,
	): PlayoffSeriesTeam => {
		const out: PlayoffSeriesTeam = {
			tid: schoolTid(slot.sid!),
			cid: cidOf(slot.sid!),
			seed: slot.seed ?? 0,
			won: game.winner !== undefined && game.winner === slot.sid ? 1 : 0,
		};
		if (game.pts) {
			out.pts = game.pts[index];
		}
		return out;
	};
	const pending = (slot: BracketSlot): PlayoffSeriesTeam => ({
		tid: -1,
		cid: -1,
		seed: slot.seed ?? 0,
		won: 0,
		pendingPlayIn: true,
	});
	type Matchup = PlayoffSeries["series"][number][number];
	// A game as a matchup, undefined while a team in it isn't known yet.
	const matchup = (
		game: BracketGame,
		waitingOk: boolean,
	): Matchup | undefined => {
		const [a, b] = game.slots;
		const gids = game.gid !== undefined ? [game.gid] : undefined;
		const isEmpty = (slot: BracketSlot) => isEmptyIn(bracket, slot);
		if (isEmpty(a) && isEmpty(b)) {
			// Nobody (a ladder's top seed's earlier bye): a place kept in the
			// bracket, drawn empty.
			return { home: { tid: -1, cid: -1, seed: 0, won: 0 } };
		}
		if (isEmpty(a) || isEmpty(b)) {
			// A bye.
			const slot = isEmpty(a) ? b : a;
			if (slot.sid === undefined) {
				return undefined;
			}
			// (Through without a game, as the pros' byes.)
			return { home: { ...team(slot, game, 0), won: 0 } };
		}
		const teams = game.slots.map((slot, i) =>
			slot.sid !== undefined
				? team(slot, game, i)
				: waitingOk && slot.from
					? pending(slot)
					: undefined,
		);
		const [x, y] = teams;
		if (!x || !y || (x.pendingPlayIn && y.pendingPlayIn)) {
			return undefined;
		}
		const out: Matchup = x.pendingPlayIn
			? { home: y, away: x }
			: { home: x, away: y };
		if (gids) {
			out.gids = gids;
		}
		return out;
	};
	// A round's matchups, or none until every one is known (as the pros'
	// next round is made once the round before it is over).
	const roundOf = (games: BracketGame[], waitingOk: boolean) => {
		const out: Matchup[] = [];
		for (const game of games) {
			const m = matchup(game, waitingOk);
			if (!m) {
				return [];
			}
			out.push(m);
		}
		return out;
	};

	let series: PlayoffSeries["series"];
	let placing: PlayoffSeries["series"] | undefined;
	// The national tournament's: each place of round 0's opening game.
	let openingOfPlace: (BracketGame | undefined)[] | undefined;
	if (bracket.kind === "ncaa") {
		const [opening = [], first = [], ...later] = bracket.rounds;
		// Round 0: the 64 places of the round of 64, each a school or its
		// opening game.
		const round0: Matchup[] = [];
		let complete = first.length > 0;
		openingOfPlace = [];
		for (const game of first) {
			for (const slot of game.slots) {
				const og = slot.from
					? opening[slot.from.game]
					: // (Put back together: no links, the region and seed line.)
						opening.find(
							(row) =>
								row.region === game.region && row.slots[0].seed === slot.seed,
						);
				openingOfPlace.push(og);
				const m = og
					? matchup(og, false)
					: slot.sid !== undefined
						? // (Straight into the round of 64, as a pro bye.)
							{
								home: {
									tid: schoolTid(slot.sid),
									cid: cidOf(slot.sid),
									seed: slot.seed ?? 0,
									won: 0,
								},
							}
						: undefined;
				if (!m) {
					complete = false;
					break;
				}
				round0.push(m);
			}
		}
		series = [
			complete ? round0 : [],
			roundOf(first, true),
			...later.map((games) => roundOf(games, false)),
		];
	} else if (bracket.kind === "event") {
		// Its championship bracket: the first games of each round, the
		// placing games after them.
		const champGames = (r: number) =>
			Math.max(1, (bracket.rounds[0]!.length * 2) / 2 ** (r + 1));
		series = bracket.rounds.map((games, r) =>
			roundOf(games.slice(0, champGames(r)), false),
		);
		placing = bracket.rounds.map((games, r) =>
			roundOf(games.slice(champGames(r)), false),
		);
	} else {
		series = bracket.rounds.map((games) => roundOf(games, false));
	}
	// Rounds after one that isn't made yet aren't either.
	const firstEmpty = series.findIndex((round) => round.length === 0);
	if (firstEmpty >= 0) {
		for (let r = firstEmpty + 1; r < series.length; r++) {
			series[r] = [];
		}
	}

	const college: CollegePlayoffInfo = {
		season,
		kind: bracket.kind,
		name: bracket.name,
	};
	if (bracket.cid !== undefined) {
		college.cid = bracket.cid;
	}
	if (bracket.regions) {
		college.regions = bracket.regions;
	}
	if (bracket.kind === "event") {
		const firstDay = bracket.rounds[0]?.[0]?.day;
		if (firstDay !== undefined && firstDay > 0) {
			college.firstDay = firstDay;
		}
		if (placing?.some((round) => round.length > 0)) {
			college.placing = placing;
		}
	}
	// (The national tournament's games aren't in order of their nights:
	// pods and regions, collegeLevel/postseason.ts bracketOfPlaced.)
	const nights = bracket.rounds.map((games) =>
		bracket.kind === "ncaa" && games.length > 0
			? ([
					Math.min(...games.map((game) => game.day)),
					Math.max(...games.map((game) => game.day)),
				] as [number, number])
			: ([games[0]?.day ?? 0, games.at(-1)?.day ?? 0] as [number, number]),
	);
	if (nights.length > 0 && nights.every(([a, b]) => a > 0 && b > 0)) {
		college.nights = nights;
		if (bracket.kind === "ncaa" && openingOfPlace) {
			const nightOf = (r: number, game: BracketGame | undefined) =>
				game && game.day === nights[r]![1] && game.day !== nights[r]![0]
					? 1
					: 0;
			college.gameNights = [
				openingOfPlace.map((game) => nightOf(0, game)),
				...bracket.rounds
					.slice(1)
					.map((games, i) => games.map((game) => nightOf(i + 1, game))),
			];
		}
	}
	if (bracket.campusRounds !== undefined) {
		college.campusRounds = bracket.campusRounds;
	}
	if (bracket.hosts && bracket.hosts.length > 0) {
		college.hosts = bracket.hosts.map(schoolTid);
	}
	if (bracket.champion !== undefined) {
		college.champion = schoolTid(bracket.champion);
	}
	if (bracket.mvp) {
		college.mvp = {
			pid: bracket.mvp.pid,
			name: bracket.mvp.name,
			tid: schoolTid(bracket.mvp.sid),
		};
	}
	return {
		season: collegePlayoffKey(season, collegePlayoffSlot(bracket)),
		currentRound: Math.max(
			0,
			series.filter((round) => round.length > 0).length - 1,
		),
		series,
		college,
	};
};

// A season's brackets the college level is playing, as rows.
export const collegePlayoffRows = (
	postseason: CollegePostseason,
	cidOf: (sid: number) => number,
) =>
	postseason.brackets.map((bracket) =>
		collegePlayoffRow(bracket, postseason.season, cidOf),
	);

// PUTTING PAST SEASONS BACK TOGETHER (from before version 98): each school's
// season row kept its seed, region and rounds won in each tournament.

// The national bracket.
export const rebuildNational = (
	rows: SchoolSeason[],
	name: string,
): CollegeBracket | undefined => {
	const field = rows.filter(
		(ss) =>
			ss.playoffRoundsWon >= 0 &&
			ss.seed !== undefined &&
			ss.tourneyRegion !== undefined,
	);
	if (field.length === 0) {
		return;
	}
	const roundsWon = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.playoffRoundsWon]),
	);
	const opening: BracketGame[] = [];
	const slotFor = (region: number, seed: number): BracketSlot => {
		const here = field.filter(
			(ss) => ss.tourneyRegion === region && ss.seed === seed,
		);
		if (here.length === 1) {
			return { sid: sidOfTid(here[0]!.tid), seed };
		}
		if (here.length === 2) {
			const winnerSs = here.find((ss) => ss.tourneyOpening === "won");
			const winner = winnerSs ? sidOfTid(winnerSs.tid) : undefined;
			opening.push({
				slots: [
					{ sid: sidOfTid(here[0]!.tid), seed },
					{ sid: sidOfTid(here[1]!.tid), seed },
				],
				day: 0,
				region,
				winner,
			});
			return { sid: winner, seed };
		}
		return {};
	};
	const rounds: BracketGame[][] = [opening, []];
	for (const region of REGIONS_DOWN) {
		for (let i = 0; i < 16; i += 2) {
			rounds[1]!.push({
				slots: [
					slotFor(region, REGION_ORDER[i]!),
					slotFor(region, REGION_ORDER[i + 1]!),
				],
				day: 0,
				region,
			});
		}
	}
	for (let r = 1; r <= 6; r++) {
		const games = rounds[r]!;
		for (const game of games) {
			game.winner = game.slots.find(
				(slot) => slot.sid !== undefined && roundsWon.get(slot.sid)! >= r,
			)?.sid;
		}
		if (r < 6) {
			const next: BracketGame[] = [];
			for (let i = 0; i < games.length; i += 2) {
				const seedOf = (game: BracketGame) =>
					game.slots.find((slot) => slot.sid === game.winner)?.seed;
				next.push({
					slots: [
						{ sid: games[i]!.winner, seed: seedOf(games[i]!) },
						{ sid: games[i + 1]!.winner, seed: seedOf(games[i + 1]!) },
					],
					day: 0,
					region: games.length >= 8 ? games[i]!.region : undefined,
				});
			}
			rounds.push(next);
		}
	}
	return {
		id: "national",
		kind: "ncaa",
		name,
		regions: REGION_NAMES,
		rounds,
		champion: rounds[6]![0]!.winner,
	};
};

// The second tournament, from seeds and rounds won.
export const rebuildSecond = (
	rows: SchoolSeason[],
	name: string,
): CollegeBracket | undefined => {
	const field = rows
		.filter((ss) => ss.secondSeed !== undefined)
		.sort((a, b) => a.secondSeed! - b.secondSeed!);
	const size = field.length;
	if (size < 2 || 2 ** Math.round(Math.log2(size)) !== size) {
		return;
	}
	const order = bracketOrder(size);
	const won = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.secondRoundsWon ?? 0]),
	);
	let games: BracketGame[] = [];
	for (let i = 0; i < size; i += 2) {
		games.push({
			slots: [
				{ sid: sidOfTid(field[order[i]! - 1]!.tid), seed: order[i] },
				{ sid: sidOfTid(field[order[i + 1]! - 1]!.tid), seed: order[i + 1] },
			],
			day: 0,
		});
	}
	const rounds: BracketGame[][] = [];
	for (let r = 1; games.length > 0; r++) {
		for (const game of games) {
			game.winner = game.slots.find(
				(slot) => slot.sid !== undefined && won.get(slot.sid)! >= r,
			)?.sid;
		}
		rounds.push(games);
		if (games.length === 1) {
			break;
		}
		const next: BracketGame[] = [];
		for (let i = 0; i < games.length; i += 2) {
			const pick = (game: BracketGame) =>
				game.slots.find((slot) => slot.sid === game.winner) ?? {};
			next.push({ slots: [pick(games[i]!), pick(games[i + 1]!)], day: 0 });
		}
		games = next;
	}
	return {
		id: "second",
		kind: "nit",
		name,
		rounds,
		champion: rounds.at(-1)![0]!.winner,
	};
};

// A conference tournament's games still kept, by the pair of sids.
export type ConfTourneyBoxes = Map<
	string,
	{ gid: number; pts: Map<number, number> }
>;
const pairKey = (a: number, b: number) => [a, b].sort().join("-");
export const confTourneyBoxes = (games: Iterable<CollegeGame>) => {
	const out: ConfTourneyBoxes = new Map();
	for (const game of games) {
		if (game.kind === "confTourney") {
			out.set(pairKey(sidOfTid(game.won.tid), sidOfTid(game.lost.tid)), {
				gid: game.gid,
				pts: new Map(game.teams.map((t) => [sidOfTid(t.tid), t.pts])),
			});
		}
	}
	return out;
};

// A conference tournament, from each school's seed and wins (a bye counts
// as getting through its round), with the scores of games whose box scores
// are still kept.
export const rebuildConf = (
	rows: SchoolSeason[],
	cid: number,
	name: string,
	boxes: ConfTourneyBoxes,
): CollegeBracket | undefined => {
	const field = rows
		.filter((ss) => ss.cid === cid && ss.confSeed !== undefined)
		.sort((a, b) => a.confSeed! - b.confSeed!);
	if (field.length < 2 || field.some((ss, i) => ss.confSeed !== i + 1)) {
		return;
	}
	const size = 2 ** Math.ceil(Math.log2(field.length));
	const order = bracketOrder(size);
	const advanced = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.confTourneyRoundsWon]),
	);
	let games: BracketGame[] = [];
	for (let i = 0; i < size; i += 2) {
		const slot = (seed: number): BracketSlot => {
			const ss = field[seed - 1];
			return ss ? { sid: sidOfTid(ss.tid), seed } : {};
		};
		games.push({ slots: [slot(order[i]!), slot(order[i + 1]!)], day: 0 });
	}
	const rounds: BracketGame[][] = [];
	for (let r = 1; games.length > 0; r++) {
		for (const game of games) {
			const [a, b] = game.slots;
			if (a.sid === undefined || b.sid === undefined) {
				// A bye: through without a game.
				game.winner = a.sid ?? b.sid;
				if (game.winner !== undefined) {
					advanced.set(game.winner, advanced.get(game.winner)! + 1);
				}
				continue;
			}
			game.winner = game.slots.find(
				(slot) => advanced.get(slot.sid!)! >= r,
			)?.sid;
			const box = boxes.get(pairKey(a.sid, b.sid));
			if (box) {
				game.gid = box.gid;
				game.pts = [box.pts.get(a.sid) ?? 0, box.pts.get(b.sid) ?? 0];
			}
		}
		rounds.push(games);
		if (games.length === 1) {
			break;
		}
		const next: BracketGame[] = [];
		for (let i = 0; i < games.length; i += 2) {
			const pick = (game: BracketGame) =>
				game.slots.find(
					(slot) => slot.sid !== undefined && slot.sid === game.winner,
				) ?? {};
			next.push({ slots: [pick(games[i]!), pick(games[i + 1]!)], day: 0 });
		}
		games = next;
	}
	return {
		id: `conf-${cid}`,
		kind: "confTourney",
		name,
		cid,
		rounds,
		champion: rounds.at(-1)![0]!.winner,
	};
};

// Every past season's tournaments as rows, for seasons with none yet: the
// season being played from its live brackets, earlier ones put back
// together from the schools' season rows (national, second, conference
// tournaments; an event only its champion, as a row of one).
export const legacyCollegePlayoffRows = ({
	schoolSeasons,
	games,
	confs,
	nationalName,
	secondName,
	postseason,
	hasRows,
}: {
	schoolSeasons: SchoolSeason[];
	games: Iterable<CollegeGame>;
	confs: { cid: number; name: string }[];
	nationalName: string;
	secondName: string;
	postseason: CollegePostseason | undefined;
	// Seasons that already have rows.
	hasRows: (season: number) => boolean;
}) => {
	const out: CollegePlayoffSeries[] = [];
	const bySeason = Map.groupBy(schoolSeasons, (row) => row.season);
	const cids = new Map<number, Map<number, number>>();
	for (const [season, rows] of bySeason) {
		cids.set(season, new Map(rows.map((ss) => [sidOfTid(ss.tid), ss.cid])));
	}
	const gamesBySeason = Map.groupBy(
		[...games].filter((game) => game.kind === "confTourney"),
		(game) => game.season,
	);
	const seasons = new Set([
		...bySeason.keys(),
		...(postseason ? [postseason.season] : []),
	]);
	for (const season of [...seasons].sort((a, b) => a - b)) {
		if (hasRows(season)) {
			continue;
		}
		const seasonCids = cids.get(season) ?? new Map<number, number>();
		const cidOf = (sid: number) => seasonCids.get(sid) ?? 0;
		if (postseason?.season === season) {
			out.push(...collegePlayoffRows(postseason, cidOf));
			continue;
		}
		const rows = bySeason.get(season) ?? [];
		const brackets: CollegeBracket[] = [];
		const national = rebuildNational(rows, nationalName);
		if (national) {
			brackets.push(national);
		}
		const second = rebuildSecond(rows, secondName);
		if (second) {
			brackets.push(second);
		}
		const boxes = confTourneyBoxes(gamesBySeason.get(season) ?? []);
		for (const conf of confs) {
			const bracket = rebuildConf(
				rows,
				conf.cid,
				`${conf.name} Tournament`,
				boxes,
			);
			if (bracket) {
				brackets.push(bracket);
			}
		}
		const events = rows
			.filter((ss) => ss.eventWon !== undefined)
			.sort((a, b) => a.eventWon!.localeCompare(b.eventWon!));
		for (const [i, ss] of events.entries()) {
			brackets.push({
				id: `event-${i}`,
				kind: "event",
				name: ss.eventWon!,
				rounds: [[{ slots: [{ sid: sidOfTid(ss.tid), seed: 1 }, {}], day: 0 }]],
				champion: sidOfTid(ss.tid),
			});
		}
		for (const bracket of brackets) {
			out.push(collegePlayoffRow(bracket, season, cidOf));
		}
	}
	return out;
};

// THE LAST LIVE BRACKETS (before version 99): an older build played the
// season's tournaments from a working copy (the collegePostseason game
// attribute) and wrote rows from it. Since then the rows are the state, and
// an event's row keeps its placing games and first day, so the season's rows
// are made again from that copy, in place of the ones it wrote.
export const liveLegacyCollegePlayoffRows = (
	postseason: CollegePostseason,
	cidOf: (sid: number) => number,
) => collegePlayoffRows(postseason, cidOf);

// A season's postseason games (made once their teams were known, gids from
// season * 100000 + 90000) that are on the schedule but in none of its rows:
// a next-round game the copy had scheduled before its round was over (rows
// make a round once the one before it is over). They're taken off and made
// again when the round is.
export const orphanCollegePostseasonGids = (
	rows: PlayoffSeries[],
	season: number,
	scheduledGids: Iterable<number>,
) => {
	const held = new Set<number>();
	for (const row of rows) {
		for (const rounds of [row.series, row.college?.placing ?? []]) {
			for (const round of rounds) {
				for (const m of round) {
					for (const gid of m.gids ?? []) {
						held.add(gid);
					}
				}
			}
		}
	}
	const lo = season * 100000 + 90000;
	const hi = (season + 1) * 100000;
	return [...scheduledGids].filter(
		(gid) => gid >= lo && gid < hi && !held.has(gid),
	);
};
