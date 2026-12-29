import { getPeriodName } from "../../../../common/getPeriodName.ts";
import type { CourtTimeline, RawEvent } from "./director.ts";

// TEAM FOULS, FOR THE SCORE BUG.
//
// The play-by-play carries every foul (a "pf..." line, `t` the team that
// committed it) and the game clock it came at, so the count on screen is
// rebuilt from it the way the sim keeps it: per period, from the line that
// starts it, plus a second count over the last two minutes of each. A team is
// in the bonus once the OTHER team has committed enough - the sim's own rule
// (see GameSim.getNumFoulsUntilBonus): a limit per regulation period, another
// per overtime, and a lower one over the last two minutes.

// In box score order: 0 the home team, 1 the visitors.
export type TeamFouls = {
	fouls: [number, number];
	bonus: [boolean, boolean];
};

export type FoulMark = TeamFouls & { t: number };

// The league's limits, as the game attribute holds them: [regulation,
// overtime, last two minutes].
export const DEFAULT_FOULS_UNTIL_BONUS: [number, number, number] = [5, 4, 2];

const LAST_TWO = 2 * 60;

const NONE: TeamFouls = { fouls: [0, 0], bonus: [false, false] };

export const buildFouls = (
	tl: Pick<CourtTimeline, "beats">,
	events: RawEvent[],
	foulsUntilBonus: readonly number[] = DEFAULT_FOULS_UNTIL_BONUS,
	// Periods in regulation: past them, it is overtime.
	numPeriods = 4,
): FoulMark[] => {
	const [regular = 5, overtime = 4, lastTwo = 2] = foulsUntilBonus;
	const marks: FoulMark[] = [];
	let period = 1;
	let fouls: [number, number] = [0, 0];
	let late: [number, number] = [0, 0];
	let clock = Infinity;
	// Between two clips of a reel, or after its last: what was called in the
	// stretch cut out is for the next one's, cut to. Until then the bug says
	// what it did as the last one ended.
	let between = false;
	const push = (t: number) => {
		between = false;
		const limit = period > numPeriods ? overtime : regular;
		const over = (k: 0 | 1) =>
			fouls[k] >= limit || (clock <= LAST_TWO && late[k] >= lastTwo);
		marks.push({
			t,
			fouls: [fouls[0], fouls[1]],
			// In the bonus: the other team over its limit.
			bonus: [over(1), over(0)],
		});
	};
	for (const b of tl.beats) {
		const e = events[b.i];
		if (!e) {
			continue;
		}
		if (e.type === "period" || e.type === "overtime") {
			period = typeof e.period === "number" ? e.period : period + 1;
			fouls = [0, 0];
			late = [0, 0];
			clock = Infinity;
			if (e.clipGap === true) {
				between = true;
			} else {
				push(b.actionStart);
			}
			continue;
		}
		if (e.type === "gameOver" && e.clipGap === true) {
			continue;
		}
		// A play shown on its own (see clipOfPlay): the period's fouls before
		// it, cut out with the rest of the game.
		if (Array.isArray(e.clipFouls)) {
			for (const f of e.clipFouls as { t: 0 | 1; clock: number }[]) {
				fouls[f.t] += 1;
				if (f.clock <= LAST_TWO) {
					late[f.t] += 1;
				}
				clock = f.clock;
			}
			push(b.preStart);
		} else if (between) {
			push(b.preStart);
		}
		if (typeof e.clock === "number") {
			clock = e.clock;
		}
		if (/^pf/.test(e.type) && (e.t === 0 || e.t === 1)) {
			const k: 0 | 1 = e.t;
			fouls[k] += 1;
			if (clock <= LAST_TWO) {
				late[k] += 1;
			}
			// (Only fouls in the last two minutes count toward its lower limit,
			// so the bonus only ever changes here.)
			push(b.actionStart);
		}
	}
	return marks;
};

// THE SCORE ON THE BUILDING'S BOARDS is the page's, and the picture is past
// lines the page has yet to put up (see show.ts goesBy): with what was scored
// in those. How much each side ([home, road]) has as the page's cursor gets
// to each event, off the play-by-play.
export type Points = readonly (readonly [number, number])[];
export const buildPoints = (events: readonly RawEvent[]): Points => {
	const out: [number, number][] = [[0, 0]];
	let [home, road] = [0, 0];
	for (const e of events) {
		if (e.type === "stat" && e.s === "pts") {
			home += e.t === 0 ? (e.amt ?? 1) : 0;
			road += e.t === 1 ? (e.amt ?? 1) : 0;
		}
		out.push([home, road]);
	}
	return out;
};
// (Each [road, home], as the page has it.)
export const scoreBy = (
	points: Points | undefined,
	score: [number, number],
	from: number,
	to: number,
): [number, number] => {
	const a = points?.[from];
	const b = points?.[to];
	return a && b && to > from
		? [score[0] + b[1] - a[1], score[1] + b[0] - a[0]]
		: score;
};

// THE MEN ON THE FLOOR, for the scoreboards with their numbers up: each side's
// five (home first, as they came on), the fouls and points of each so far - as the
// box score counts them, up as the line they come with is.
// (`last`: the last of his side called for a foul.)
export type ManLine = {
	pid: number;
	pf: number;
	pts: number;
	last?: true;
};
// What each side has of the rest of the box score, for a board that adds it up.
const SUMMED = [
	"fg",
	"fga",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"tov",
	"stl",
	"blk",
] as const;
export type SideSums = Record<(typeof SUMMED)[number], number>;
export type MenMark = {
	t: number;
	men: [ManLine[], ManLine[]];
	sums: [SideSums, SideSums];
};
const NO_SUMS = Object.fromEntries(SUMMED.map((s) => [s, 0])) as SideSums;

export const buildMen = (
	tl: Pick<CourtTimeline, "beats">,
	events: RawEvent[],
): MenMark[] => {
	const marks: MenMark[] = [];
	const five: [number[], number[]] = [[], []];
	const line = new Map<number, ManLine>();
	const of = (pid: number): ManLine => line.get(pid) ?? { pid, pf: 0, pts: 0 };
	let sums: MenMark["sums"] = [NO_SUMS, NO_SUMS];
	const called: [number?, number?] = [];
	const lines = (side: 0 | 1) =>
		five[side].map((pid): ManLine =>
			pid === called[side] ? { ...of(pid), last: true } : of(pid),
		);
	let k = 0;
	for (const [i, e] of events.entries()) {
		if (e.t !== 0 && e.t !== 1) {
			continue;
		}
		const side: 0 | 1 = e.t;
		if (e.type === "stat" && typeof e.pid === "number") {
			if (e.s === "gs") {
				five[side].push(e.pid);
			} else if (e.s === "pts" || e.s === "pf") {
				const was = of(e.pid);
				line.set(e.pid, { ...was, [e.s]: was[e.s as "pts"] + (e.amt ?? 1) });
				if (e.s === "pf") {
					called[side] = e.pid;
				}
			} else if ((SUMMED as readonly string[]).includes(e.s)) {
				const s = e.s as keyof SideSums;
				const mine = { ...sums[side], [s]: sums[side][s] + (e.amt ?? 1) };
				sums = side === 0 ? [mine, sums[1]] : [sums[0], mine];
			} else {
				continue;
			}
		} else if (e.type === "sub" && Array.isArray(e.pids)) {
			const off: number[] = Array.isArray(e.pidsOff) ? e.pidsOff : [];
			five[side] = [
				...five[side].filter((pid) => !off.includes(pid)),
				...e.pids,
			];
		} else {
			continue;
		}
		while (k < tl.beats.length && tl.beats[k]!.i < i) {
			k += 1;
		}
		const beat = tl.beats[k];
		// (A game shown from the middle - a play on its own - never had its fives
		// named; one staged only so far goes no further.)
		if (!beat || five[0].length !== 5 || five[1].length !== 5) {
			continue;
		}
		const mark: MenMark = {
			t: e.s === "gs" ? 0 : beat.actionStart,
			men: [lines(0), lines(1)],
			sums,
		};
		if (marks.at(-1)?.t === mark.t) {
			marks.pop();
		}
		marks.push(mark);
	}
	return marks;
};

// The last of them by timeline time t.
const markAt = <T extends { t: number }>(
	marks: readonly T[],
	t: number,
): T | undefined => {
	let lo = 0;
	let hi = marks.length - 1;
	let found: T | undefined;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (marks[mid]!.t <= t) {
			found = marks[mid];
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return found;
};
export const menAt = (marks: readonly MenMark[], t: number) =>
	markAt(marks, t)?.men;
export const sumsAt = (marks: readonly MenMark[], t: number) =>
	markAt(marks, t)?.sums;

// The fouls at timeline time t.
export const foulsAt = (marks: FoulMark[], t: number): TeamFouls =>
	markAt(marks, t) ?? NONE;

// THE FINAL HORN: from it on, the bug says the game is over - FINAL, or
// FINAL/OT after overtime - where the clock was, not the last period and a
// clock stopped at 0:00 through the handshakes.
export const isFinal = (
	tl: Pick<CourtTimeline, "beats">,
	t: number,
): boolean => {
	const k = tl.beats.findLastIndex((b) => b.type === "gameOver");
	if (k < 0) {
		return false;
	}
	// (The horn itself: the end of the last period, just before.)
	const before = tl.beats[k - 1];
	const horn = before?.type === "endOfPeriod" ? before : tl.beats[k]!;
	return t >= horn.actionStart;
};
// (A period as the bug carries it: "Q4", "OT", "2OT".)
export const periodText = (period: number, numPeriods: number): string => {
	const over = period - numPeriods;
	return over > 0
		? over === 1
			? "OT"
			: `${over}OT`
		: `${getPeriodName(numPeriods, true)}${period}`;
};
// (The last period, so carried.)
export const finalText = (period: string): string =>
	/OT$/.test(period) ? `FINAL/${period}` : "FINAL";

// BETWEEN PERIODS: from the horn that ends one (not the last) until the
// next one starts, the bug says so where the clock was - END Q1, HALF at
// halftime, END Q3, END OT - not the period just ended and 0.0.
export const isBreak = (
	tl: Pick<CourtTimeline, "beats">,
	t: number,
): boolean => {
	const { beats } = tl;
	let lo = 0;
	let hi = beats.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (beats[mid]!.actionStart <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	const next = beats[k + 1];
	return (
		k >= 0 &&
		beats[k]!.type === "endOfPeriod" &&
		next !== undefined &&
		next.type !== "gameOver"
	);
};
// (The period just ended, as the bug carries it, and how many a game has.)
export const breakText = (period: string, numPeriods: number): string => {
	const n = /^[A-Z](\d+)$/.exec(period);
	return n && numPeriods % 2 === 0 && Number(n[1]) === numPeriods / 2
		? "HALF"
		: `END ${period}`;
};

// THE SHOT CLOCK ON THE BUG: whole seconds, the way it counts - and in its
// last five, tenths and in red, the way the clock in the building shows them
// and a broadcast's bug carries them as it runs out.
export const SHOT_LOW = 5;
export const SHOT_LOW_INK = "#ff5040";
export const shotClockText = (shot: number): string => {
	const tenths = Math.max(0, Math.ceil(shot * 10 - 1e-6) / 10);
	return tenths < SHOT_LOW ? tenths.toFixed(1) : String(Math.ceil(shot - 1e-6));
};
