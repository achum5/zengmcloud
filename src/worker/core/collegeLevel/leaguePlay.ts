import { shuffle } from "../../../common/random.ts";
import {
	collegeWeekday,
	type CollegeCalendar,
	type ConfProfile,
} from "./calendar.ts";

// LEAGUE PLAY: which schools meet in each round of a conference's season
// (a round robin, or travel partners' weekends), and the nights each round
// is played on, as the conference's real schedule has them (calendar.ts
// profiles).

export type Pair = [number, number];
export const pairKey = (a: number, b: number) =>
	a < b ? `${a}-${b}` : `${b}-${a}`;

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

// ARRANGING A SEASON: the order of its rounds, and who's home first, by
// what real ones look like (every Division I conference, 2023-24 to
// 2026-27): two weeks or more before a rematch, no long runs of home or
// away games, rivals about mid-season and again in the last round.

// Rounds between two meetings of the same schools, at least (two league
// nights a week, so over two weeks: real leagues' 10th percentile is 14 to
// 19 days, their median about 30).
const MIN_REMATCH_ROUNDS = 5;
const ARRANGE_TRIES = 1200;

// `rounds` put in order, `finale` (one of them) last. Every pair's meetings
// go home and home in turn. A pair that meets an odd number of times has
// its extra game at one or the other's, shared out so that every school is
// home as often as away; the others' first home is free. Both the order and
// those are improved a random swap at a time.
const arrangeRounds = (
	rounds: Pair[][],
	finale: Pair[] | undefined,
	{
		minRematch = MIN_REMATCH_ROUNDS,
		maxRun = 2,
	}: { minRematch?: number; maxRun?: number } = {},
): Pair[][] => {
	const indexOfKey = new Map<string, number>();
	const indexOfSid = new Map<number, number>();
	const pairs: Pair[] = [];
	const meetings: number[] = [];
	const sidIndex = (sid: number) => {
		let i = indexOfSid.get(sid);
		if (i === undefined) {
			i = indexOfSid.size;
			indexOfSid.set(sid, i);
		}
		return i;
	};
	const pairIndex = ([a, b]: Pair) => {
		const key = pairKey(a, b);
		let i = indexOfKey.get(key);
		if (i === undefined) {
			i = pairs.length;
			indexOfKey.set(key, i);
			pairs.push([a, b]);
			meetings.push(0);
			sidIndex(a);
			sidIndex(b);
		}
		return i;
	};
	const rows = rounds.map((round) =>
		round.map((game) => {
			const i = pairIndex(game);
			meetings[i]! += 1;
			return i;
		}),
	);

	const odd = pairs.map((_, i) => i).filter((i) => meetings[i]! % 2 === 1);
	const extraHomes = balanceHomes(odd.map((i) => pairs[i]!));
	const even: number[] = [];
	for (const i of pairs.keys()) {
		if (meetings[i]! % 2 === 0) {
			even.push(i);
			if (Math.random() < 0.5) {
				pairs[i]!.reverse();
			}
		}
	}
	for (const [j, i] of odd.entries()) {
		pairs[i] = extraHomes[j]!;
	}
	// (From here on pairs[i][0] is home the first time.)
	const homeIdx = pairs.map(([a]) => indexOfSid.get(a)!);
	const awayIdx = pairs.map(([, b]) => indexOfSid.get(b)!);

	const last = finale ? rounds.indexOf(finale) : -1;
	const order = rounds.map((_, r) => r).filter((r) => r !== last);
	shuffle(order);
	const free = order.length;
	if (last >= 0) {
		order.push(last);
	}
	const finalePairs = new Set(last >= 0 ? rows[last] : []);

	const lastRound = new Int32Array(pairs.length);
	const met = new Int32Array(pairs.length);
	const run = new Int32Array(indexOfSid.size);
	const play = (sid: number, side: 1 | -1) => {
		const now = run[sid]!;
		const next = now * side > 0 ? now + side : side;
		run[sid] = next;
		const over = Math.abs(next) - maxRun;
		return over > 0 ? over * over : 0;
	};
	const cost = () => {
		lastRound.fill(-1);
		met.fill(0);
		run.fill(0);
		let total = 0;
		for (let pos = 0; pos < order.length; pos++) {
			for (const i of rows[order[pos]!]!) {
				const before = lastRound[i]!;
				if (before >= 0) {
					const short = minRematch - (pos - before);
					if (short > 0) {
						total += 5 * short * short;
					}
				} else if (finalePairs.has(i) && meetings[i] === 2) {
					// The rivals' first game: around the middle of the season.
					const at = pos / order.length;
					total += at < 0.25 || at > 0.6 ? 2 : 0;
				}
				lastRound[i] = pos;
				const swap = met[i]! % 2 === 1;
				met[i]! += 1;
				total += play(homeIdx[i]!, swap ? -1 : 1);
				total += play(awayIdx[i]!, swap ? 1 : -1);
			}
		}
		return total;
	};
	const flip = (i: number) => {
		const home = homeIdx[i]!;
		homeIdx[i] = awayIdx[i]!;
		awayIdx[i] = home;
		pairs[i]!.reverse();
	};
	const pick = (n: number) => Math.floor(Math.random() * n);
	let best = cost();
	for (let t = 0; t < ARRANGE_TRIES && best > 0; t++) {
		let undo: () => void;
		if (free >= 2 && (even.length === 0 || t % 3 === 0)) {
			const x = pick(free);
			const y = pick(free);
			const swap = () => {
				const r = order[x]!;
				order[x] = order[y]!;
				order[y] = r;
			};
			swap();
			undo = swap;
		} else if (even.length > 0) {
			const i = even[pick(even.length)]!;
			flip(i);
			undo = () => {
				flip(i);
			};
		} else {
			break;
		}
		const now = cost();
		if (now <= best) {
			best = now;
		} else {
			undo();
		}
	}

	met.fill(0);
	return order.map((r) =>
		rows[r]!.map((i) => {
			const [a, b] = pairs[i]!;
			const swap = met[i]! % 2 === 1;
			met[i]! += 1;
			return (swap ? [b, a] : [a, b]) as Pair;
		}),
	);
};

// A conference's rounds: whole times through everybody (circle method),
// then rounds of rematches for the games left over. The finale is the
// rivals' round, which the circle pairs in its round 0. With `skips` each
// school misses that many of the others (the ACC: 18 games among 18
// schools, two opponents twice and one not at all).
export const confRounds = (
	sids: number[],
	games: number,
	rivals: Pair[] = [],
	skips = 0,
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
	const [rivalRound, ...others] = circleRounds(list);
	if (!rivalRound || n < 2) {
		return { rounds: [], rivalKeys };
	}
	shuffle(others);
	const oddSize = n % 2 === 1;

	// Not everybody: rounds left out altogether (an odd conference has a
	// school sitting out of each, so it always plays everybody).
	if (!oddSize) {
		others.splice(0, Math.max(skips, n - 1 - games));
	}
	const once = [rivalRound, ...others];
	const perPass = oddSize ? n - 1 : once.length;

	const rounds: Pair[][] = [];
	let left = games;
	while (left >= perPass) {
		// (Copies: the finale is one round, found by identity.)
		rounds.push(...once.map((round) => [...round]));
		left -= perPass;
	}
	if (left > 0) {
		let block = once.slice(0, left);
		if (oddSize) {
			// In any set of rounds each school sits out at most once, so one
			// more round than the rematches and a game dropped for each school
			// that would have one too many (a perfect matching of them: tried
			// over other sets of rounds until one is found).
			for (let attempt = 0; attempt < 300; attempt++) {
				shuffle(others);
				const tryBlock = [rivalRound, ...others].slice(0, left + 1);
				const count = new Map<number, number>();
				for (const sid of tryBlock.flat().flat()) {
					count.set(sid, (count.get(sid) ?? 0) + 1);
				}
				const over = sids.filter((sid) => (count.get(sid) ?? 0) > left);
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
		rounds.push(...block.map((round) => [...round]));
	}
	// The rivals' last meeting ends the season: the last copy of their round
	// (the rematches' if it's among them, in full or with games dropped).
	const rivalPairs = new Set(rivalRound.map(([a, b]) => pairKey(a, b)));
	const finale = rounds.findLast((round) =>
		round.every(([a, b]) => rivalPairs.has(pairKey(a, b))),
	);
	return { rounds: arrangeRounds(rounds, finale), rivalKeys };
};

// TRAVEL PARTNERS

// The pairs that travel together: rivals first, then the nearest two left,
// over and over (an odd one out travels alone).
const partnersOf = (
	sids: number[],
	rivals: Pair[],
	distance: (a: number, b: number) => number,
) => {
	const left = new Set(sids);
	const pairs: Pair[] = [];
	for (const [a, b] of rivals) {
		if (left.has(a) && left.has(b)) {
			pairs.push([a, b]);
			left.delete(a);
			left.delete(b);
		}
	}
	while (left.size >= 2) {
		let best: Pair | undefined;
		let bestD = Infinity;
		const list = [...left];
		for (let i = 0; i < list.length; i++) {
			for (let j = i + 1; j < list.length; j++) {
				const d = distance(list[i]!, list[j]!) + Math.random();
				if (d < bestD) {
					bestD = d;
					best = [list[i]!, list[j]!];
				}
			}
		}
		pairs.push(best!);
		left.delete(best![0]);
		left.delete(best![1]);
	}
	for (const sid of left) {
		pairs.push([sid, -1]);
	}
	shuffle(pairs);
	return pairs;
};

// A travel-partner league's rounds (Big Sky, SWAC, Southland, OVC,
// Conference USA, Ivy): each weekend two partners visit two others, one at
// each on the first night and the other way round on the second; partners
// meet each other on their own, the first league game and the last (an odd
// number of pairs: on the weekend a pair has nobody to visit). Undefined
// when the league's size and games don't make whole weekends.
export const podRounds = (
	sids: number[],
	games: number,
	rivals: Pair[],
	distance: (a: number, b: number) => number,
) => {
	const n = sids.length;
	if (n < 6) {
		return;
	}
	const pairs = partnersOf(sids, rivals, distance);
	const m = pairs.length;
	const solo = pairs.some(([, b]) => b === -1);
	const byes = m % 2 === 1;
	let numPairRounds: number;
	let partnerGames: number;
	if (byes) {
		// Everyone twice, partners on their bye weekends.
		if (solo || games !== 2 * (n - 1)) {
			return;
		}
		numPairRounds = 2 * m;
		partnerGames = 0;
	} else if (solo) {
		if (games !== 2 * (n - 1)) {
			return;
		}
		numPairRounds = 2 * (m - 1);
		partnerGames = 2;
	} else {
		partnerGames = games % 2 === 0 ? 2 : 1;
		numPairRounds = (games - partnerGames) / 2;
		if (numPairRounds < m - 1 || numPairRounds > 2 * (m - 1)) {
			return;
		}
	}

	// Which pair visits which, by weekend: once through (circle method),
	// then again for as many of those weekends as it takes, a pair of pairs
	// hosting one and visiting the other.
	const list = Array.from({ length: m }, (_, i) => i);
	if (byes) {
		list.push(-1);
	}
	const once = circleRounds(list);
	shuffle(once);
	const weekends = [
		...once,
		...once.slice(0, numPairRounds - once.length).map((round) => [...round]),
	];
	// Weekends without a return trip are shared out so that everyone hosts
	// half of them; an odd one over, each pair hosts one night of it.
	const single = once.slice(numPairRounds - once.length);
	const splitWeekend = !byes && single.length % 2 === 1 ? single[0] : undefined;
	const pairRounds = arrangeRounds(
		weekends.filter((round) => round !== splitWeekend),
		undefined,
		// (Weekends: three between meetings, no three in a row at home.)
		{ minRematch: Math.min(3, once.length - 1), maxRun: 1 },
	);
	if (splitWeekend) {
		pairRounds.splice(
			1 + Math.floor(Math.random() * (pairRounds.length - 1)),
			0,
			splitWeekend,
		);
	}

	const rounds: Pair[][] = [];
	const podStarts = new Set<number>();
	const partnersMet = new Set<number>();
	const keep = (games: Pair[]) =>
		games.filter(([a, b]) => a !== -1 && b !== -1);
	if (partnerGames === 2) {
		rounds.push(keep(pairs.map(([a, b]) => [a, b] as Pair)));
	}
	for (const pairRound of pairRounds) {
		const first: Pair[] = [];
		const second: Pair[] = [];
		if (byes) {
			// The pair with nobody to visit: partners play each other on the
			// second night.
			const busy = new Set(pairRound.flat());
			const i = list.find((i) => i !== -1 && !busy.has(i))!;
			const p = pairs[i]!;
			second.push(partnersMet.has(i) ? [p[1], p[0]] : [p[0], p[1]]);
			partnersMet.add(i);
		}
		for (const [hi, vi] of pairRound) {
			const [h1, h2] = pairs[hi]!;
			const [v1, v2] = pairs[vi]!;
			first.push([h1, v1], [h2, v2]);
			if (pairRound === splitWeekend) {
				second.push([v2, h1], [v1, h2]);
			} else {
				second.push([h1, v2], [h2, v1]);
			}
		}
		podStarts.add(rounds.length);
		rounds.push(keep(first), keep(second));
	}
	if (partnerGames >= 1) {
		rounds.push(keep(pairs.map(([a, b]) => [b, a] as Pair)));
	}
	return { rounds, podStarts, partners: pairs };
};

// NIGHTS

// A round's nights, [day, share][], and where it sits in its week: A the
// first league night, B the second, S a week's only league game, T one of
// three, E before Christmas.
export type Slot = {
	nights: [number, number][];
	pos: "A" | "B" | "S" | "T" | "E";
	week: number;
};

const mondayOf = (cal: CollegeCalendar, day: number) =>
	day - ((collegeWeekday(cal.season, day) + 6) % 7);
// The night of this weekday (0 Sunday) in the week starting on Monday
// `monday`.
const nightOf = (monday: number, weekday: number) =>
	monday + ((weekday + 6) % 7);

const shares = (list: [number, number][]) => {
	const out = new Map<number, number>();
	for (const [w, share] of list) {
		out.set(w, (out.get(w) ?? 0) + share);
	}
	return out;
};
// The first and second nights' shares of a week with two league games.
export const weekShares = (profile: ConfProfile) => ({
	first: shares(profile.weeks.map(([a, , share]) => [a, share])),
	second: shares(profile.weeks.map(([, b, share]) => [b, share])),
	single: shares(
		profile.single && profile.single.length > 0
			? profile.single
			: [[profile.weeks[0]?.[1] ?? 6, 1]],
	),
});

// The night league play gets going after Christmas: the conference's night
// nearest New Year's Day + start.
export const confMainStart = (cal: CollegeCalendar, profile: ConfProfile) => {
	const target = cal.newYear + profile.start;
	const { first, second } = weekShares(profile);
	const weekdays = new Set([...first.keys(), ...second.keys()]);
	let best = target;
	let bestD = Infinity;
	for (let day = target - 3; day <= target + 3; day++) {
		const d = Math.abs(day - target) + (day < target ? 0.5 : 0);
		if (
			weekdays.has(collegeWeekday(cal.season, day)) &&
			!cal.noGames.has(day) &&
			d < bestD
		) {
			best = day;
			bestD = d;
		}
	}
	return best;
};

// The last night of a conference's regular season, its real one (power
// leagues: the Saturday or Sunday a week before Selection Sunday), at
// least a night before its tournament.
export const confLastRegularDay = (
	cal: CollegeCalendar,
	profile: ConfProfile,
) =>
	Math.min(
		cal.selectionSunday + profile.end,
		cal.selectionSunday + (profile.days[0] ?? 0) - 2,
		cal.lastRegularDay,
	);

// Nights of the rounds before Christmas (days from Thanksgiving, a week
// earlier if that's Christmas week).
const earlySlots = (cal: CollegeCalendar, profile: ConfProfile): Slot[] =>
	(profile.early ?? []).map((round, i) => {
		const days = new Map<number, number>();
		for (const offset of round) {
			let day = cal.thanksgiving + offset;
			while (day >= Math.min(...cal.noGames) - 1 || cal.noGames.has(day)) {
				day -= 7;
			}
			days.set(day, (days.get(day) ?? 0) + 1);
		}
		return { nights: [...days], pos: "E", week: -1 - i };
	});

// The nights of every round of a conference's season: its early rounds,
// then from its start to its last night its two nights a week, a week with
// one league game here and there when there are more weeks than rounds
// (spread out, never the last), three-game weeks when there are fewer.
export const leagueSlots = (
	cal: CollegeCalendar,
	profile: ConfProfile,
	numRounds: number,
	lastDay: number,
): Slot[] => {
	const early = earlySlots(cal, profile);
	const lastEarly = Math.max(
		0,
		...early.flatMap((s) => s.nights.map(([d]) => d)),
	);
	const start = Math.max(confMainStart(cal, profile), lastEarly + 2);
	const { first, second, single } = weekShares(profile);
	const ok = (day: number) =>
		day >= start && day <= lastDay && !cal.noGames.has(day);
	const nightsOf = (monday: number, list: Map<number, number>) =>
		[...list]
			.map(([w, share]) => [nightOf(monday, w), share] as [number, number])
			.filter(([day]) => ok(day));
	const weeks: number[] = [];
	for (let monday = mondayOf(cal, start); monday <= lastDay; monday += 7) {
		weeks.push(monday);
	}
	type Week = { monday: number; kind: 1 | 2 | 3 };
	const plan: Week[] = weeks.map((monday) => ({ monday, kind: 2 }));
	const build = () => {
		const out: Slot[] = [];
		for (const [w, { monday, kind }] of plan.entries()) {
			const a = nightsOf(monday, first);
			const b = nightsOf(monday, second);
			if (kind === 1) {
				const s = nightsOf(monday, single);
				const list = s.length > 0 ? s : b.length > 0 ? b : a;
				if (list.length > 0) {
					out.push({ nights: list, pos: "S", week: w });
				}
				continue;
			}
			if (kind === 3 && a.length > 0 && b.length > 0) {
				// A third night: between the two when they're four or more
				// nights apart (Tue/Thu/Sat), else two nights before the first
				// (Tue/Thu/Sat from Thu/Sat, Mon/Wed/Sat from Wed/Sat).
				const lastA = Math.max(...a.map(([d]) => d));
				const firstB = Math.min(...b.map(([d]) => d));
				const firstA = Math.min(...a.map(([d]) => d));
				const mid = firstB - lastA >= 4 ? lastA + 2 : firstA - 2;
				const t: Slot = {
					nights: ok(mid) ? [[mid, 1]] : [],
					pos: "T",
					week: w,
				};
				if (t.nights.length > 0) {
					if (mid < firstA) {
						out.push(t, { nights: a, pos: "A", week: w });
					} else {
						out.push({ nights: a, pos: "A", week: w }, t);
					}
					out.push({ nights: b, pos: "B", week: w });
					continue;
				}
			}
			if (a.length > 0 && b.length > 0) {
				out.push(
					{ nights: a, pos: "A", week: w },
					{ nights: b, pos: "B", week: w },
				);
			} else if (a.length > 0 || b.length > 0) {
				out.push({ nights: b.length > 0 ? b : a, pos: "S", week: w });
			}
		}
		// The league's last night, off its weekly pattern (the America
		// East's Tuesday after the last Saturday), a night of its own.
		const lastNight = Math.max(
			0,
			...out.flatMap((slot) => slot.nights.map(([d]) => d)),
		);
		if (lastNight > 0 && lastNight < lastDay - 1 && ok(lastDay)) {
			out.push({ nights: [[lastDay, 1]], pos: "S", week: plan.length });
		}
		return out;
	};
	const wanted = Math.max(0, numRounds - early.length);
	let slots = build();
	const inner = plan.slice(1, -1);
	const spread = (count: number, pool: Week[]) => {
		const picked: Week[] = [];
		for (let i = 0; i < Math.min(count, pool.length); i++) {
			picked.push(
				pool[
					Math.floor(((i + 0.5) * pool.length) / Math.min(count, pool.length))
				]!,
			);
		}
		return picked;
	};
	if (slots.length > wanted) {
		for (const week of spread(slots.length - wanted, inner)) {
			week.kind = 1;
		}
		slots = build();
		// (Still too many: the first weeks go too.)
		while (slots.length > wanted && slots.length > 0) {
			slots.shift();
		}
	} else if (slots.length < wanted) {
		for (const week of spread(wanted - slots.length, inner)) {
			week.kind = 3;
		}
		slots = build();
	}
	return [...early, ...slots];
};

// Travel partners' nights: each weekend's two nights (Thu/Sat, Fri/Sat,
// Sat/Mon), the partners' own games a single night (the Saturday) before
// the first weekend and on the last night. Undefined if the weekends from
// the conference's start (or up to two weeks before it, not Christmas
// week) don't hold them.
export const podSlots = (
	cal: CollegeCalendar,
	profile: ConfProfile,
	rounds: Pair[][],
	podStarts: Set<number>,
	lastDay: number,
): Slot[] | undefined => {
	const [w1, w2] = profile.pods!;
	const weekendNight = w1 === 6 ? 0 : 1;
	const units: [number, number][] = [];
	const start = confMainStart(cal, profile);
	const valid = (day: number) => day <= lastDay && !cal.noGames.has(day);
	const unitOf = (monday: number): [number, number] => {
		const d1 = nightOf(monday, w1);
		const d2 =
			w2 > w1 || w2 === 0 ? nightOf(monday, w2) : nightOf(monday + 7, w2);
		return [d1, d2];
	};
	for (let monday = mondayOf(cal, start); ; monday += 7) {
		const u = unitOf(monday);
		if (u[1] > lastDay) {
			break;
		}
		if (u[0] >= start - 2 && valid(u[0]) && valid(u[1])) {
			units.push(u);
		}
	}
	const numPods = podStarts.size;
	const leading = podStarts.has(0) ? 0 : 1;
	const trailing = rounds.length - 2 * numPods - leading;
	// The last night on its own if it's past the last weekend.
	const lastAlone = trailing > 0 && (units.at(-1)?.[1] ?? 0) < lastDay - 1;
	const needed = numPods + leading + (trailing > 0 && !lastAlone ? 1 : 0);
	// Short of weekends: earlier ones, back to the conference's December
	// league games if it has them (else to the middle of December), never
	// Christmas week.
	const floor =
		profile.early && profile.early.length > 0
			? cal.thanksgiving + Math.min(...profile.early.flat()) - 1
			: cal.examsTo;
	const christmasEve = Math.min(...cal.noGames) - 1;
	for (
		let monday = mondayOf(cal, start) - 7;
		units.length < needed;
		monday -= 7
	) {
		const u = unitOf(monday);
		if (u[1] <= floor) {
			break;
		}
		if (
			valid(u[0]) &&
			valid(u[1]) &&
			(u[1] < christmasEve || u[0] > christmasEve + 3)
		) {
			units.unshift(u);
		}
	}
	if (units.length < needed) {
		return;
	}
	// Spare weekends: some pairs of rounds a week apart instead of one trip
	// (a week with one league game, as the Ivy has many), spread out; any
	// left over, league play starts that much later.
	const spare = units.length - needed;
	const splits = Math.min(spare, numPods);
	const use = units.slice(units.length - needed - splits);
	const split = new Set<number>();
	for (let i = 0; i < splits; i++) {
		split.add(Math.floor(((i + 0.5) * numPods) / splits));
	}
	const slots: Slot[] = [];
	let u = 0;
	if (leading) {
		slots.push({ nights: [[use[u]![weekendNight], 1]], pos: "S", week: u });
		u += 1;
	}
	for (let i = 0; i < numPods; i++) {
		if (split.has(i)) {
			slots.push({ nights: [[use[u]![weekendNight], 1]], pos: "S", week: u });
			u += 1;
			slots.push({ nights: [[use[u]![weekendNight], 1]], pos: "S", week: u });
			u += 1;
			continue;
		}
		const [d1, d2] = use[u]!;
		slots.push(
			{ nights: [[d1, 1]], pos: "A", week: u },
			{ nights: [[d2, 1]], pos: "B", week: u },
		);
		u += 1;
	}
	if (trailing > 0) {
		const night = lastAlone ? lastDay : use[u]![weekendNight];
		slots.push({ nights: [[night, 1]], pos: "S", week: u });
	}
	return slots;
};
