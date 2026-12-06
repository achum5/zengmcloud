import { shuffle } from "../../../common/random.ts";
import { schoolTid } from "../../../common/college.ts";
import type {
	CollegeConf,
	CollegeRivalry,
	CollegeRivalryWhen,
	CollegeScheduleGame,
	School,
} from "../../../common/collegeTypes.ts";
import { g } from "../../util/index.ts";
import {
	collegeCalendar,
	collegeWeekday,
	confProfile,
	PATTERNS,
	type CollegeCalendar,
	type ConfPattern,
	type ConfProfile,
} from "./calendar.ts";
import { collegeRivalries } from "./rivalries.ts";

// The college season on the pro calendar. Days count from the pro regular
// season's opening night (day 1, October 21), so a college day is a
// calendar date; the season's real dates (opening night, Feast Week,
// Selection Sunday...) are worked out for each season by calendar.ts. The
// pro regular season is about 174 calendar days long and the college one
// is spread over it by how far the pro season has gone (season.ts).
export const PRO_SEASON_CALENDAR_DAYS = 174;
// About the end of the regular season (recruiting weeks; a season's own is
// collegeCalendar(season).lastRegularDay).
export const REGULAR_SEASON_LAST_DAY = 139;

// Every school's regular season: 31 games (28 plus a 3-game early-season
// event, the real D1 limit), conference games by its conference's profile
// (calendar.ts), the rest non-conference.
export const NUM_GAMES = 31;

// Big programs host smaller ones (buy games): the chance the one with more
// prestige is at home, by how far apart they are. A power program hosts
// about 85-90% of its games against low-majors, as real ones do; equals
// share home games evenly.
export const bigHostChance = (prestigeA: number, prestigeB: number) =>
	0.5 + 0.42 * Math.tanh((prestigeA - prestigeB) / 25);

type Pair = [number, number];
const pairKey = (a: number, b: number) => (a < b ? `${a}-${b}` : `${b}-${a}`);

const weightedPick = <T>(items: [T, number][]): T | undefined => {
	let total = 0;
	for (const [, w] of items) {
		total += w;
	}
	if (total <= 0) {
		return items[0]?.[0];
	}
	let r = Math.random() * total;
	for (const [item, w] of items) {
		r -= w;
		if (r <= 0) {
			return item;
		}
	}
	return items.at(-1)![0];
};

// Who plays which night: a school's nights with a game.
class Nights {
	private days = new Map<number, Set<number>>();
	of(sid: number) {
		let set = this.days.get(sid);
		if (!set) {
			set = new Set();
			this.days.set(sid, set);
		}
		return set;
	}
	add(sid: number, day: number) {
		this.of(sid).add(day);
	}
	// Free to play this night: no game that night, nor (unless back-to-backs
	// are allowed) the night before or after.
	free(sid: number, day: number, backToBack = false) {
		const set = this.of(sid);
		return (
			!set.has(day) && (backToBack || (!set.has(day - 1) && !set.has(day + 1)))
		);
	}
	// Nights to the nearest game (99 if none).
	gap(sid: number, day: number) {
		let best = 99;
		for (const d of this.of(sid)) {
			best = Math.min(best, Math.abs(d - day));
		}
		return best;
	}
}

// CONFERENCE PLAY

// Circle-method round robin over an already ordered list (even length, -1 a
// bye): round 0 pairs list[i] with list[n-1-i].
const circleRounds = (list: number[]) => {
	const order = [...list];
	const n = order.length;
	const rounds: Pair[][] = [];
	for (let r = 0; r < n - 1; r++) {
		const round: Pair[] = [];
		for (let i = 0; i < n / 2; i++) {
			const a = order[i]!;
			const b = order[n - 1 - i]!;
			if (a !== -1 && b !== -1) {
				round.push(r % 2 === 0 ? [a, b] : [b, a]);
			}
		}
		rounds.push(round);
		order.splice(1, 0, order.pop()!);
	}
	return rounds;
};

// A perfect matching of these schools using these games (small, so a plain
// search), or undefined.
const perfectMatching = (sids: number[], games: Pair[]) => {
	const out: Pair[] = [];
	const left = new Set(sids);
	const search = (): boolean => {
		if (left.size === 0) {
			return true;
		}
		const a = left.values().next().value!;
		for (const game of games) {
			const b = game[0] === a ? game[1] : game[1] === a ? game[0] : undefined;
			if (b !== undefined && left.has(b)) {
				left.delete(a);
				left.delete(b);
				out.push(game);
				if (search()) {
					return true;
				}
				out.pop();
				left.add(a);
				left.add(b);
			}
		}
		return false;
	};
	return search() ? out : undefined;
};

// Home and away for games two schools play once: along an Euler tour, so
// each school is home in half of them (one over, at most).
const balanceHomes = (games: Pair[]) => {
	const adj = new Map<number, { to: number; i: number }[]>();
	const add = (a: number, b: number, i: number) => {
		let list = adj.get(a);
		if (!list) {
			list = [];
			adj.set(a, list);
		}
		list.push({ to: b, i });
	};
	const edges: Pair[] = games.map(([a, b]) => [a, b]);
	for (const [i, [a, b]] of edges.entries()) {
		add(a, b, i);
		add(b, a, i);
	}
	// Odd schools to a dummy, so every school has an even number of games
	// (a copy: the dummy joins adj in the loop).
	const DUMMY = -2;
	for (const [sid, list] of Array.from(adj)) {
		if (list.length % 2 === 1) {
			const i = edges.length;
			edges.push([sid, DUMMY]);
			add(sid, DUMMY, i);
			add(DUMMY, sid, i);
		}
	}
	const used = new Set<number>();
	const oriented: Pair[] = [];
	for (const start of adj.keys()) {
		// Hierholzer, walking edges in order: each walked edge is "from home".
		const stack = [start];
		while (stack.length > 0) {
			const v = stack.at(-1)!;
			const list = adj.get(v)!;
			let next: { to: number; i: number } | undefined;
			while (list.length > 0) {
				const e = list.pop()!;
				if (!used.has(e.i)) {
					next = e;
					break;
				}
			}
			if (next) {
				used.add(next.i);
				if (next.i < games.length) {
					oriented[next.i] = [v, next.to];
				}
				stack.push(next.to);
			} else {
				stack.pop();
			}
		}
	}
	return games.map((game, i) => oriented[i] ?? game);
};

// A conference's rounds: everyone once (circle method), then the
// rematches its profile calls for, the last round of them the rivals'
// (their second meeting, the season finale). Rivals are put where the
// circle pairs them in its round 0, which is played mid-season the first
// time around.
export const confRounds = (
	sids: number[],
	games: number,
	rivals: Pair[] = [],
) => {
	const n = sids.length;
	const size = n % 2 === 0 ? n : n + 1;
	const list: number[] = new Array(size).fill(undefined);
	const placed = new Set<number>();
	const rivalKeys = new Set<string>();
	let i = 0;
	for (const [a, b] of rivals) {
		if (i >= size / 2) {
			break;
		}
		if (
			!sids.includes(a) ||
			!sids.includes(b) ||
			placed.has(a) ||
			placed.has(b)
		) {
			continue;
		}
		list[i] = a;
		list[size - 1 - i] = b;
		placed.add(a);
		placed.add(b);
		rivalKeys.add(pairKey(a, b));
		i += 1;
	}
	const rest = sids.filter((sid) => !placed.has(sid));
	shuffle(rest);
	if (size > n) {
		rest.push(-1);
	}
	for (let j = 0; j < size; j++) {
		if (list[j] === undefined) {
			list[j] = rest.shift()!;
		}
	}
	const single = circleRounds(list);
	const m = single.length;

	// Rematches: each school plays `extra` more league games.
	const extra = Math.max(0, games - (n - 1));
	// Rounds of the second time through, round 0 last.
	const second = Array.from({ length: m }, (_, j) =>
		single[(j + 1) % m]!.map(([a, b]) => [b, a] as Pair),
	);
	let block: Pair[][] = [];
	if (extra > 0) {
		const odd = n % 2 === 1;
		// An odd conference: in any set of rounds each school sits out at
		// most once, so one more round than the rematches and a game dropped
		// for each school that would have one too many (a perfect matching
		// of them: tried over other sets of rounds until one is found).
		const numRounds = Math.min(m, odd ? extra + 1 : extra);
		const consecutive = Array.from(
			{ length: numRounds },
			(_, j) => m - numRounds + j,
		);
		block = consecutive.map((j) => [...second[j]!]);
		if (odd && numRounds > extra) {
			for (let attempt = 0; attempt < 300; attempt++) {
				let idx = consecutive;
				if (attempt > 0) {
					const others = Array.from({ length: m - 1 }, (_, j) => j);
					shuffle(others);
					idx = [
						...others.slice(0, numRounds - 1).sort((x, y) => x - y),
						m - 1,
					];
				}
				const tryBlock = idx.map((j) => [...second[j]!]);
				const count = new Map<number, number>();
				for (const round of tryBlock) {
					for (const [a, b] of round) {
						count.set(a, (count.get(a) ?? 0) + 1);
						count.set(b, (count.get(b) ?? 0) + 1);
					}
				}
				const over = sids.filter((sid) => (count.get(sid) ?? 0) > extra);
				if (over.length % 2 === 1) {
					continue;
				}
				const overSet = new Set(over);
				const candidates = tryBlock
					.flat()
					.filter(
						([a, b]) =>
							overSet.has(a) && overSet.has(b) && !rivalKeys.has(pairKey(a, b)),
					);
				shuffle(candidates);
				const drop = perfectMatching(over, candidates);
				if (drop) {
					const dropKeys = new Set(drop.map(([a, b]) => pairKey(a, b)));
					block = tryBlock.map((round) =>
						round.filter(([a, b]) => !dropKeys.has(pairKey(a, b))),
					);
					break;
				}
			}
		}
	}

	// The first time through: round 0 (the rivals') about mid-season, or
	// last if they only meet once; not right before its own rematch.
	const rematch = new Set(block.flat().map(([a, b]) => pairKey(a, b)));
	let first: Pair[][] = single;
	if (games < n - 1) {
		// Fewer games than a round robin: the first rounds, round 0 last.
		first = [...single.slice(1, games), single[0]!];
	} else {
		const target = extra > 0 ? Math.floor(m * 0.55) : m - 1;
		for (const p of [target, target - 1, target + 1, target - 2]) {
			const order = Array.from(
				{ length: m },
				(_, j) => single[(((j - p) % m) + m) % m]!,
			);
			const last = order.at(-1)!;
			const next = block[0] ?? [];
			const nextKeys = new Set(next.map(([a, b]) => pairKey(a, b)));
			first = order;
			if (!last.some(([a, b]) => nextKeys.has(pairKey(a, b)))) {
				break;
			}
		}
	}

	// Home and away: rematches are home and home; games played once are
	// balanced over each school's schedule.
	const once: { r: number; k: number }[] = [];
	for (const [r, round] of first.entries()) {
		for (const [k, [a, b]] of round.entries()) {
			if (!rematch.has(pairKey(a, b))) {
				once.push({ r, k });
			}
		}
	}
	const firstCopy = first.map((round) => [...round]);
	const balanced = balanceHomes(once.map(({ r, k }) => firstCopy[r]![k]!));
	for (const [j, { r, k }] of once.entries()) {
		firstCopy[r]![k] = balanced[j]!;
	}
	// A rematch's home team is the first meeting's away team.
	const homeOfFirst = new Map<string, number>();
	for (const round of firstCopy) {
		for (const [a, b] of round) {
			homeOfFirst.set(pairKey(a, b), a);
		}
	}
	const blockCopy = block.map((round) =>
		round.map(([a, b]) => {
			const home = homeOfFirst.get(pairKey(a, b));
			return (home === a ? [b, a] : [a, b]) as Pair;
		}),
	);
	return { rounds: [...firstCopy, ...blockCopy], rivalKeys };
};

// A week's league nights: [nights, share][] per game slot.
type Slot = { nights: [number, number][] };

const DAY_MS_WEEKDAY = (cal: CollegeCalendar, day: number) =>
	collegeWeekday(cal.season, day);

// Three-game weeks (when a conference has more rounds than two-game weeks
// hold): single nights a night apart.
const THREE: Record<ConfPattern, number[]> = {
	tueSat: [2, 4, 6],
	wedSat: [1, 3, 6],
	thuSat: [2, 4, 6],
	monSat: [1, 3, 6],
	friSun: [2, 5, 0],
	ivy: [2, 5, 6],
};

// Days of the week's nights (weekday 0 Sunday) for the week starting on
// Monday `monday`.
const nightOf = (monday: number, weekday: number) =>
	monday + ((weekday + 6) % 7);

const weekSlots = (
	pattern: ConfPattern,
	monday: number,
	three: boolean,
): Slot[] => {
	if (three) {
		return THREE[pattern].map((w) => ({ nights: [[nightOf(monday, w), 1]] }));
	}
	const [mid, end] = PATTERNS[pattern];
	return [mid, end].map((nights) => ({
		nights: nights.map(([w, share]) => [nightOf(monday, w), share]),
	}));
};

// The nights a conference's rounds are played on, one slot a round.
const confSlots = (
	cal: CollegeCalendar,
	profile: ConfProfile,
	numRounds: number,
	lastDay: number,
) => {
	const clip = (slot: Slot, from: number, to: number): Slot => ({
		nights: slot.nights.filter(
			([day]) => day >= from && day <= to && !cal.noGames.has(day),
		),
	});
	const mondayOf = (day: number) => day - ((DAY_MS_WEEKDAY(cal, day) + 6) % 7);

	// Early December games (Big Ten style): the week after Feast Week.
	const early: Slot[] = [];
	if (profile.start === "earlyDec" && (profile.earlyGames ?? 0) > 0) {
		const monday = cal.feastWeek[1] + 1;
		early.push(
			...weekSlots(profile.pattern, monday, false).slice(0, profile.earlyGames),
		);
	}
	const startDay = confMainStart(cal, profile);
	const wanted = Math.max(0, numRounds - early.length);

	const weeks: number[] = [];
	for (let monday = mondayOf(startDay); monday <= lastDay; monday += 7) {
		weeks.push(monday);
	}
	const build = (threes: Set<number>) => {
		const slots: Slot[] = [];
		for (const monday of weeks) {
			for (const slot of weekSlots(
				profile.pattern,
				monday,
				threes.has(monday),
			)) {
				const clipped = clip(slot, startDay, lastDay);
				if (clipped.nights.length > 0) {
					slots.push(clipped);
				}
			}
		}
		return slots;
	};
	let slots = build(new Set());
	if (slots.length < wanted) {
		// Three-game weeks, spread out (not the first or last week).
		const inner = weeks.slice(1, -1);
		const need = wanted - slots.length;
		const threes = new Set<number>();
		for (let i = 0; i < Math.min(need, inner.length); i++) {
			threes.add(
				inner[
					Math.floor(((i + 0.5) * inner.length) / Math.min(need, inner.length))
				]!,
			);
		}
		slots = build(threes);
	}
	if (slots.length > wanted) {
		// Weeks with one game: drop midweek nights spread over the season,
		// never the last weekend (the finale).
		const drop = slots.length - wanted;
		const midweek = slots
			.map((slot, i) => ({ slot, i }))
			.filter(
				({ slot, i }) =>
					i < slots.length - 1 &&
					!slot.nights.some(([day]) =>
						[0, 6].includes(DAY_MS_WEEKDAY(cal, day)),
					),
			);
		const pool =
			midweek.length >= drop
				? midweek
				: slots.slice(0, -1).map((slot, i) => ({ slot, i }));
		const dropped = new Set<number>();
		for (let k = 0; k < drop && k < pool.length; k++) {
			dropped.add(pool[Math.floor(((k + 0.5) * pool.length) / drop)]!.i);
		}
		slots = slots.filter((_, i) => !dropped.has(i));
	}
	return [...early, ...slots];
};

// The last night of a conference's regular season: two nights before its
// tournament starts (power leagues: the Sunday a week before Selection
// Sunday).
export const confLastRegularDay = (
	cal: CollegeCalendar,
	profile: ConfProfile,
) => {
	const limit = Math.min(
		cal.lastRegularDay,
		cal.selectionSunday + profile.days[0]! - 2,
	);
	// The finale on the weekend: its main weekend night (and the night
	// after, if that's a weekend night of the conference's too).
	const weekend = PATTERNS[profile.pattern][1].map(([w]) => w);
	let day = limit;
	while (collegeWeekday(cal.season, day) !== weekend[0]) {
		day -= 1;
	}
	const next = (weekend[0]! + 1) % 7;
	return weekend.includes(next) && day + 1 <= limit ? day + 1 : day;
};

// When league play is on for a conference (non-conference games stop the
// night before), early December games aside.
const confMainStart = (cal: CollegeCalendar, profile: ConfProfile) =>
	profile.start === "midDec"
		? cal.examsTo - 1
		: profile.start === "newYear"
			? cal.newYear + 1
			: cal.newYear - 4;

// NON-CONFERENCE NIGHTS

// How busy a night is in real Division I, before conference play: opening
// week full, the exam lull, the holidays, Saturdays biggest.
const WEEKDAY_SHARE = [0.9, 0.9, 1, 1, 0.8, 1, 1.3];
const nightWeight = (cal: CollegeCalendar, day: number) => {
	let w = 1;
	if (day < cal.opener + 7) {
		w = 1.6;
	} else if (day >= cal.feastWeek[0] && day <= cal.feastWeek[1]) {
		w = 0.8;
	} else if (day >= cal.examsFrom && day <= cal.examsTo) {
		w = 0.45;
	} else if (day > cal.examsTo && day < cal.newYear - 7) {
		w = 1.2;
	} else if (day >= cal.newYear - 7) {
		w = 0.8;
	}
	return w * WEEKDAY_SHARE[DAY_MS_WEEKDAY(cal, day)]!;
};
const spacing = (gap: number) =>
	gap >= 4 ? 1 : gap === 3 ? 0.8 : gap === 2 ? 0.4 : 0;

// A rivalry's usual nights.
const rivalryWindow = (
	cal: CollegeCalendar,
	when: CollegeRivalryWhen,
): [number, number] =>
	when === "nov"
		? [cal.opener + 7, cal.feastWeek[0] - 1]
		: when === "holiday"
			? [cal.examsTo + 1, cal.newYear - 3]
			: [cal.feastWeek[1] + 1, cal.examsTo];

// THE SCHEDULE

export const makeCollegeSchedule = (
	schools: Pick<School, "sid" | "cid" | "prestige">[],
	firstGid: number,
	// Each school's early-season event nights (postseason.ts makeEvents).
	eventDays: Map<number, number[]> = new Map(),
	options: {
		season?: number;
		confs?: CollegeConf[];
		rivalries?: CollegeRivalry[];
	} = {},
) => {
	const season =
		options.season ?? (Math.floor(firstGid / 100000) || g.get("season"));
	const cal = collegeCalendar(season);
	const confList = options.confs ?? g.get("collegeConfs") ?? [];
	const confByCid = new Map(confList.map((c) => [c.cid, c]));
	const rivalries = options.rivalries ?? collegeRivalries();
	const prestigeBySid = new Map(schools.map((s) => [s.sid, s.prestige]));
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));
	const bySid = new Set(schools.map((s) => s.sid));
	const nights = new Nights();
	for (const [sid, days] of eventDays) {
		for (const day of days) {
			nights.add(sid, day);
		}
	}
	const out: {
		home: number;
		away: number;
		day: number;
		conf: boolean;
		neutral?: boolean;
	}[] = [];
	const gamesOf = new Map(
		schools.map((s) => [s.sid, eventDays.get(s.sid)?.length ?? 0]),
	);
	const met = new Set<string>();
	const put = (
		home: number,
		away: number,
		day: number,
		conf: boolean,
		neutral?: boolean,
	) => {
		out.push({ home, away, day, conf, neutral });
		nights.add(home, day);
		nights.add(away, day);
		gamesOf.set(home, gamesOf.get(home)! + 1);
		gamesOf.set(away, gamesOf.get(away)! + 1);
		met.add(pairKey(home, away));
	};

	const byConf = new Map<number, number[]>();
	for (const s of schools) {
		const list = byConf.get(s.cid) ?? [];
		list.push(s.sid);
		byConf.set(s.cid, list);
	}
	const windowEnd = new Map<number, number>();
	const tierOf = (sid: number) => confByCid.get(cidBySid.get(sid)!)?.tier ?? 3;

	// League play first: every conference on its own nights.
	for (const [cid, sids] of byConf) {
		const profile = confProfile(confByCid.get(cid), sids.length);
		const mainStart = confMainStart(cal, profile);
		for (const sid of sids) {
			windowEnd.set(sid, mainStart - 1);
		}
		if (sids.length < 2 || profile.games === 0) {
			continue;
		}
		const lastDay = confLastRegularDay(cal, profile);
		const rivals = rivalries
			.filter(
				({ sids: [a, b] }) =>
					cidBySid.get(a) === cid && cidBySid.get(b) === cid,
			)
			.map(({ sids: [a, b] }) => [a, b] as Pair);
		shuffle(rivals);
		const { rounds } = confRounds(sids, profile.games, rivals);
		const slots = confSlots(cal, profile, rounds.length, lastDay);
		const backToBack = profile.pattern === "ivy";
		for (const [r, round] of rounds.entries()) {
			const slot = slots[Math.min(r, slots.length - 1)]!;
			const order = [...round];
			shuffle(order);
			for (const [home, away] of order) {
				const ok = (day: number) =>
					nights.free(home, day, backToBack) &&
					nights.free(away, day, backToBack);
				let day = weightedPick(slot.nights.filter(([d]) => ok(d)));
				if (day === undefined) {
					// Off the usual nights, as near as it can be.
					const near = slot.nights[0]![0];
					for (const d of [
						near + 1,
						near - 1,
						near + 2,
						near - 2,
						near + 3,
						near - 3,
					]) {
						if (d <= lastDay && !cal.noGames.has(d) && ok(d)) {
							day = d;
							break;
						}
					}
				}
				put(home, away, day ?? slot.nights[0]![0], true);
			}
		}
	}

	// Non-conference rivals on their usual weekend.
	const needed = (sid: number) => NUM_GAMES - gamesOf.get(sid)!;
	for (const rivalry of rivalries) {
		const [a, b] = rivalry.sids;
		if (
			!bySid.has(a) ||
			!bySid.has(b) ||
			cidBySid.get(a) === cidBySid.get(b) ||
			met.has(pairKey(a, b)) ||
			needed(a) <= 0 ||
			needed(b) <= 0
		) {
			continue;
		}
		const [from, to] = rivalryWindow(cal, rivalry.when ?? "dec");
		const options: [number, number][] = [];
		for (
			let day = from;
			day <= Math.min(to, windowEnd.get(a)!, windowEnd.get(b)!);
			day++
		) {
			if (!cal.noGames.has(day) && nights.free(a, day) && nights.free(b, day)) {
				const w = DAY_MS_WEEKDAY(cal, day);
				options.push([day, w === 6 ? 4 : w === 0 ? 1 : 0.4]);
			}
		}
		const day = weightedPick(options);
		if (day === undefined) {
			continue;
		}
		// Home and home in turn by season (the first named hosts in even
		// years), or a neutral floor.
		const [home, away] = season % 2 === 0 ? [a, b] : [b, a];
		put(home, away, day, false, rivalry.neutral ? true : undefined);
	}

	// Non-conference pairs: everyone up to 31 games, against other
	// conferences, nobody twice.
	const pairs: Pair[] = [];
	const need = new Map(schools.map((s) => [s.sid, Math.max(0, needed(s.sid))]));
	const takePair = (a: number, b: number) => {
		pairs.push([a, b]);
		met.add(pairKey(a, b));
		need.set(a, need.get(a)! - 1);
		need.set(b, need.get(b)! - 1);
	};
	const allowed = (a: number, b: number) =>
		a !== b && cidBySid.get(a) !== cidBySid.get(b) && !met.has(pairKey(a, b));
	for (let pass = 0; pass < NUM_GAMES * 3; pass++) {
		const pending = schools
			.map((s) => s.sid)
			.filter((sid) => need.get(sid)! > 0);
		if (pending.length < 2) {
			break;
		}
		shuffle(pending);
		pending.sort((a, b) => need.get(b)! - need.get(a)!);
		const used = new Set<number>();
		let any = false;
		for (const a of pending) {
			if (used.has(a) || need.get(a)! <= 0) {
				continue;
			}
			const b = pending.find(
				(b) => !used.has(b) && need.get(b)! > 0 && allowed(a, b),
			);
			if (b === undefined) {
				continue;
			}
			used.add(a);
			used.add(b);
			takePair(a, b);
			any = true;
		}
		if (!any) {
			break;
		}
	}
	// Whoever is still short: swap into a pair already made.
	for (let guard = 0; guard < 2000; guard++) {
		const short = schools.map((s) => s.sid).filter((sid) => need.get(sid)! > 0);
		if (short.length === 0) {
			break;
		}
		shuffle(short);
		const a = short[0]!;
		const b = short.find((b) => b !== a && allowed(a, b));
		if (b !== undefined) {
			takePair(a, b);
			continue;
		}
		// A pair (c, d) becomes (a, c) and (x, d), x another short school
		// (or a again if it's short two).
		const xs = need.get(a)! >= 2 ? [a, ...short.slice(1)] : short.slice(1);
		let done = false;
		const start = Math.floor(Math.random() * pairs.length);
		for (let k = 0; k < pairs.length && !done; k++) {
			const idx = (start + k) % pairs.length;
			const [c, d] = pairs[idx]!;
			for (const [p, q] of [
				[c, d],
				[d, c],
			] as Pair[]) {
				if (!allowed(a, p)) {
					continue;
				}
				const x = xs.find((x) =>
					x === a ? allowed(a, q) && q !== p : allowed(x, q),
				);
				if (x !== undefined) {
					pairs.splice(idx, 1);
					met.delete(pairKey(c, d));
					need.set(c, need.get(c)! + 1);
					need.set(d, need.get(d)! + 1);
					takePair(a, p);
					takePair(x, q);
					done = true;
					break;
				}
			}
		}
		if (!done) {
			break;
		}
	}

	// One school left a game short (an odd number of games to go round): a
	// 32nd game for a school that has room, as the 2026-27 limit allows.
	for (const a of schools
		.map((s) => s.sid)
		.filter((sid) => need.get(sid)! > 0)) {
		const b = schools
			.map((s) => s.sid)
			.filter((b) => allowed(a, b) && !eventDays.has(b))
			.sort((x, y) => need.get(y)! - need.get(x)!)[0];
		if (b !== undefined) {
			takePair(a, b);
		}
	}

	// Their nights: the opening week first (everyone plays in it), then the
	// most crowded schedules first, each on a night both are free, well
	// spaced, by how busy real nights are.
	const range = (sid: number) => [cal.opener, windowEnd.get(sid)!] as const;
	const openerDone = new Set<number>();
	const dayFor = (a: number, b: number, openingWeek: boolean) => {
		const from = cal.opener;
		const to = openingWeek
			? cal.opener + 6
			: Math.min(range(a)[1], range(b)[1]);
		const options: [number, number][] = [];
		for (let day = from; day <= to; day++) {
			if (
				cal.noGames.has(day) ||
				!nights.free(a, day) ||
				!nights.free(b, day)
			) {
				continue;
			}
			const w =
				nightWeight(cal, day) *
				spacing(nights.gap(a, day)) *
				spacing(nights.gap(b, day));
			if (w > 0) {
				options.push([day, w * w]);
			}
		}
		return weightedPick(options);
	};
	shuffle(pairs);
	const late: Pair[] = [];
	for (const [a, b] of pairs) {
		if (!openerDone.has(a) && !openerDone.has(b)) {
			const day = dayFor(a, b, true);
			if (day !== undefined) {
				openerDone.add(a);
				openerDone.add(b);
				const [home, away] = homeAway(a, b);
				put(home, away, day, false, neutralChance(a, b, day));
				continue;
			}
		}
		late.push([a, b]);
	}
	// (Games to fit over the nights a school has before league play.)
	const nonConf = new Map<number, number>();
	for (const [a, b] of pairs) {
		nonConf.set(a, (nonConf.get(a) ?? 0) + 1);
		nonConf.set(b, (nonConf.get(b) ?? 0) + 1);
	}
	const crowd = (sid: number) =>
		(nonConf.get(sid) ?? 0) / Math.max(1, windowEnd.get(sid)! - cal.opener);
	late.sort(
		(x, y) =>
			Math.max(crowd(y[0]), crowd(y[1])) - Math.max(crowd(x[0]), crowd(x[1])),
	);
	for (const [a, b] of late) {
		let day = dayFor(a, b, false);
		if (day === undefined) {
			// Nowhere well spaced: any night both are free, even back to back.
			const to = Math.min(range(a)[1], range(b)[1]);
			for (let d = cal.opener; d <= to; d++) {
				if (
					!cal.noGames.has(d) &&
					!nights.of(a).has(d) &&
					!nights.of(b).has(d)
				) {
					day = d;
					break;
				}
			}
		}
		const [home, away] = homeAway(a, b);
		put(
			home,
			away,
			day ?? cal.opener,
			false,
			neutralChance(a, b, day ?? cal.opener),
		);
	}

	function homeAway(a: number, b: number): Pair {
		const hostChance = bigHostChance(
			prestigeBySid.get(a)!,
			prestigeBySid.get(b)!,
		);
		return Math.random() < hostChance ? [a, b] : [b, a];
	}
	// Big programs' December showcases at neutral floors.
	function neutralChance(a: number, b: number, day: number) {
		return tierOf(a) <= 2 &&
			tierOf(b) <= 2 &&
			prestigeBySid.get(a)! >= 60 &&
			prestigeBySid.get(b)! >= 60 &&
			day >= cal.dec1 &&
			Math.random() < 0.4
			? true
			: undefined;
	}

	out.sort((x, y) => x.day - y.day);
	let gid = firstGid;
	return out.map(({ home, away, day, conf, neutral }): CollegeScheduleGame => {
		const game: CollegeScheduleGame = {
			gid: gid++,
			day,
			homeTid: schoolTid(home),
			awayTid: schoolTid(away),
			kind: conf ? "conf" : "reg",
		};
		if (neutral) {
			game.neutralSite = true;
		}
		return game;
	});
};
