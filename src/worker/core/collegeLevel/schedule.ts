import { shuffle } from "../../../common/random.ts";
import { schoolTid } from "../../../common/college.ts";
import type {
	CollegeScheduleGame,
	School,
} from "../../../common/collegeTypes.ts";

// The college season on the pro calendar. Days count from the pro regular
// season's opening night (day 1, late October), so a college day is a
// calendar date: the opener in early November, conference play from New
// Year's, the end of the regular season in early March. The pro regular
// season is about 174 calendar days long and the college one is spread over
// it by how far the pro season has gone (calendar.ts).
export const PRO_SEASON_CALENDAR_DAYS = 174;
export const COLLEGE_OPENER_DAY = 14; // Nov 3
export const NON_CONF_LAST_DAY = 71; // Dec 30
export const CONF_FIRST_DAY = 73; // Jan 1
export const REGULAR_SEASON_LAST_DAY = 139; // Mar 8
// Feast Week: the early-season events (postseason.ts), nobody else plays.
export const EVENT_FIRST_DAY = 33; // Nov 22
export const EVENT_LAST_DAY = 40; // Nov 29

export const NUM_GAMES = 31;
const MAX_CONF_GAMES = 20;

export const confGamesTarget = (numTeams: number) =>
	Math.min(2 * (numTeams - 1), MAX_CONF_GAMES);

// Circle-method round robin. Odd counts get a bye (-1) each round.
const roundRobin = (ids: number[]) => {
	const list = [...ids];
	if (list.length % 2 === 1) {
		list.push(-1);
	}
	const n = list.length;
	const rounds: [number, number][][] = [];
	for (let r = 0; r < n - 1; r++) {
		const round: [number, number][] = [];
		for (let i = 0; i < n / 2; i++) {
			const a = list[i]!;
			const b = list[n - 1 - i]!;
			if (a !== -1 && b !== -1) {
				round.push(r % 2 === 0 ? [a, b] : [b, a]);
			}
		}
		rounds.push(round);
		list.splice(1, 0, list.pop()!);
	}
	return rounds;
};

// Rounds of games (nobody twice in a round): non-conference first, then
// conference play. Small conferences play a double round robin, big ones
// everybody once plus some rematches, up to 20 conference games; the rest of
// a 31-game season is non-conference.
// Big programs host smaller ones (buy games): the chance the one with more
// prestige is at home, by how far apart they are. A power program hosts
// about 85-90% of its games against low-majors, as real ones do; equals
// share home games evenly.
export const bigHostChance = (prestigeA: number, prestigeB: number) =>
	0.5 + 0.42 * Math.tanh((prestigeA - prestigeB) / 25);

export const makeRounds = (
	schools: Pick<School, "sid" | "cid" | "prestige">[],
	// Games each school already has (its early-season event's).
	eventGames: Map<number, number> = new Map(),
) => {
	const prestigeBySid = new Map(schools.map((s) => [s.sid, s.prestige]));
	const byConf = new Map<number, number[]>();
	for (const s of schools) {
		const list = byConf.get(s.cid) ?? [];
		list.push(s.sid);
		byConf.set(s.cid, list);
	}
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));

	const gamesPlayed = new Map(
		schools.map((s) => [s.sid, eventGames.get(s.sid) ?? 0]),
	);
	const homeGames = new Map(schools.map((s) => [s.sid, 0]));
	const confRounds: [number, number][][] = [];
	for (const sids of byConf.values()) {
		if (sids.length < 2) {
			continue;
		}
		const shuffled = [...sids];
		shuffle(shuffled);
		const single = roundRobin(shuffled);
		const target = confGamesTarget(sids.length);
		const gamesPerRound = (2 * Math.floor(sids.length / 2)) / sids.length;
		const numRounds = Math.round(target / gamesPerRound);
		for (let r = 0; r < numRounds; r++) {
			const pass = Math.floor(r / single.length);
			const round = single[r % single.length]!.map(
				([a, b]) => (pass % 2 === 0 ? [a, b] : [b, a]) as [number, number],
			);
			(confRounds[r] ??= []).push(...round);
			for (const [a, b] of round) {
				gamesPlayed.set(a, gamesPlayed.get(a)! + 1);
				gamesPlayed.set(b, gamesPlayed.get(b)! + 1);
				homeGames.set(a, homeGames.get(a)! + 1);
			}
		}
	}

	const needed = new Map(
		schools.map((s) => [
			s.sid,
			Math.max(0, NUM_GAMES - gamesPlayed.get(s.sid)!),
		]),
	);
	const met = new Set<string>();
	const key = (a: number, b: number) => (a < b ? `${a}-${b}` : `${b}-${a}`);
	const nonConfRounds: [number, number][][] = [];
	for (let attempt = 0; attempt < NUM_GAMES * 3; attempt++) {
		const pending = schools
			.map((s) => s.sid)
			.filter((sid) => needed.get(sid)! > 0);
		if (pending.length < 2) {
			break;
		}
		shuffle(pending);
		pending.sort((a, b) => needed.get(b)! - needed.get(a)!);
		const used = new Set<number>();
		const round: [number, number][] = [];
		for (const a of pending) {
			if (used.has(a)) {
				continue;
			}
			const partner =
				pending.find(
					(b) =>
						b !== a &&
						!used.has(b) &&
						cidBySid.get(b) !== cidBySid.get(a) &&
						!met.has(key(a, b)),
				) ??
				pending.find(
					(b) => b !== a && !used.has(b) && cidBySid.get(b) !== cidBySid.get(a),
				) ??
				pending.find((b) => b !== a && !used.has(b));
			if (partner === undefined) {
				continue;
			}
			used.add(a);
			used.add(partner);
			met.add(key(a, partner));
			needed.set(a, needed.get(a)! - 1);
			needed.set(partner, needed.get(partner)! - 1);
			const hostChance = bigHostChance(
				prestigeBySid.get(a)!,
				prestigeBySid.get(partner)!,
			);
			const aHome =
				Math.abs(hostChance - 0.5) > 0.1
					? Math.random() < hostChance
					: homeGames.get(a)! === homeGames.get(partner)!
						? Math.random() < 0.5
						: homeGames.get(a)! < homeGames.get(partner)!;
			const game: [number, number] = aHome ? [a, partner] : [partner, a];
			homeGames.set(game[0], homeGames.get(game[0])! + 1);
			round.push(game);
		}
		if (round.length === 0) {
			break;
		}
		nonConfRounds.push(round);
	}

	return { nonConfRounds, confRounds, cidBySid };
};

// Rounds evenly over [first, last], one calendar day each (rounds beyond the
// days available share days, which only a 40-team conference would need).
const spreadDays = (numRounds: number, first: number, last: number) =>
	Array.from({ length: numRounds }, (_, i) =>
		numRounds <= 1
			? first
			: Math.round(first + ((last - first) * i) / (numRounds - 1)),
	);

// A round's games spread over the days until the next round, as real
// schools play on every night of the week: a school still plays once a
// round, and each pro day has its share of college games rather than all
// 180 of a round at once.
const spreadRound = (
	round: [number, number][],
	day: number,
	nextDay: number,
) => {
	const span = Math.max(1, nextDay - day);
	return round.map((game) => ({
		game,
		day: day + Math.floor(Math.random() * span),
	}));
};

// Non-conference rounds over the days before conference play, Feast Week
// left out: each round its own run of days, so nobody plays twice on one.
const spreadNonConf = (rounds: [number, number][][]) => {
	const days: number[] = [];
	for (let day = COLLEGE_OPENER_DAY; day <= NON_CONF_LAST_DAY; day++) {
		if (day < EVENT_FIRST_DAY || day > EVENT_LAST_DAY) {
			days.push(day);
		}
	}
	const out: { game: [number, number]; day: number }[] = [];
	for (const [i, round] of rounds.entries()) {
		const from = Math.floor((i * days.length) / rounds.length);
		const to = Math.max(
			from + 1,
			Math.floor(((i + 1) * days.length) / rounds.length),
		);
		for (const game of round) {
			out.push({
				game,
				day: days[
					Math.min(
						days.length - 1,
						from + Math.floor(Math.random() * (to - from)),
					)
				]!,
			});
		}
	}
	return out;
};

export const makeCollegeSchedule = (
	schools: Pick<School, "sid" | "cid" | "prestige">[],
	firstGid: number,
	eventGames?: Map<number, number>,
) => {
	const { nonConfRounds, confRounds, cidBySid } = makeRounds(
		schools,
		eventGames,
	);
	const games: CollegeScheduleGame[] = [];
	let gid = firstGid;
	for (const { game, day } of spreadNonConf(nonConfRounds)) {
		const [homeSid, awaySid] = game;
		games.push({
			gid: gid++,
			day,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: cidBySid.get(homeSid) === cidBySid.get(awaySid) ? "conf" : "reg",
		});
	}
	const stretches = [
		{
			rounds: confRounds,
			days: spreadDays(
				confRounds.length,
				CONF_FIRST_DAY,
				REGULAR_SEASON_LAST_DAY,
			),
			end: REGULAR_SEASON_LAST_DAY + 1,
		},
	];
	for (const { rounds, days, end } of stretches) {
		for (const [i, round] of rounds.entries()) {
			const spread = spreadRound(round, days[i]!, days[i + 1] ?? end);
			for (const { game, day } of spread) {
				const [homeSid, awaySid] = game;
				games.push({
					gid: gid++,
					day,
					homeTid: schoolTid(homeSid),
					awayTid: schoolTid(awaySid),
					kind:
						cidBySid.get(homeSid) === cidBySid.get(awaySid) ? "conf" : "reg",
				});
			}
		}
	}
	return games;
};
