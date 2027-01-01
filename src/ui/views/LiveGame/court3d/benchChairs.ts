import { BENCH_SEATS, type Side, benchEnd } from "./geometry.ts";

// WHICH CHAIR ON HIS BENCH EACH MAN SITS IN. Each has his own, in roster
// order, and sits in it all game - when the bench has chairs enough: a
// league whose teams carry more men than it has (BENCH_SEATS) can't give
// every man one of his own. Then a man back from the floor sits in his own
// chair if nobody is in it, or else in the empty one nearest it - never in
// one somebody is sat in, or on his way to (there are always chairs enough
// for everybody not on the floor, with five out there, up to a roster of
// BENCH_SEATS + 5; past that, a man with none to go to isn't on the bench).
//
// The director picks each man's chair as he heads back to the bench and
// puts it down with the moment (CourtTimeline.chairs): the bench in the
// picture reads it back, so a man walks to the chair he sits in.

// When the men sat on the bench as the game opens are in their chairs
// from (ms): before anything (and as a number, not -Infinity, so it says
// the same once put into words).
export const FROM_THE_START = -1e9;

// A man's chair, from a moment on: none, a man with no chair to go to.
export type ChairAt = { pid: number; t: number; chair: number | undefined };

// A college bench keeps chairs at its end nearest the table for the
// assistant coaches (see crew.ts STAFF_CHAIRS): this many, of each team's.
// The players' own run from the bench's far end for the left team (its
// chair 0 out by the baseline) and from past the kept ones for the right
// team (its chair 0 by the table) - each team's chairs it sits in.
export const chairRange = (
	team: Side,
	kept: number,
): readonly [number, number] =>
	benchEnd(team) === 0 ? [0, BENCH_SEATS - kept] : [kept, BENCH_SEATS];

// Each man's own chair: his place in his team's roster order (some past
// the end of the bench, on a long roster).
export const homeChairs = (
	roster: readonly { pid: number; team: Side }[],
	kept = 0,
): Map<number, number> => {
	const out = new Map<number, number>();
	const count: [number, number] = [
		chairRange(0, kept)[0],
		chairRange(1, kept)[0],
	];
	for (const p of roster) {
		out.set(p.pid, count[p.team]++);
	}
	return out;
};

// The chair for a man on his way back to the bench: the one he had, if
// nobody else has it now; his own, if it is free; the empty one nearest his
// own (toward the bench's far end, the nearer two the same); none, the
// bench full.
export const pickChair = (
	had: number | undefined,
	home: number,
	held: ReadonlySet<number>,
	chairs = BENCH_SEATS,
	// (The first of them he may sit in - see chairRange.)
	lo = 0,
): number | undefined => {
	if (had !== undefined && had >= lo && had < chairs && !held.has(had)) {
		return had;
	}
	if (home >= lo && home < chairs && !held.has(home)) {
		return home;
	}
	const h = Math.max(lo, Math.min(home, chairs - 1));
	let best: number | undefined;
	for (let k = lo; k < chairs; k++) {
		if (
			!held.has(k) &&
			(best === undefined || Math.abs(k - h) <= Math.abs(best - h))
		) {
			best = k;
		}
	}
	return best;
};

// Who sits where as the game opens: everybody off the floor in a chair -
// his own, then (a long roster) the men with none of their own in the
// empty ones nearest the end of the bench; the men on the floor down for
// their own, for when they come off, where nobody else is sat in it.
export const firstChairs = (
	roster: readonly { pid: number; team: Side }[],
	onFloor: (pid: number) => boolean,
	chairs = BENCH_SEATS,
	kept = 0,
): Map<number, number> => {
	const home = homeChairs(roster, kept);
	// (Each team's own chairs: see chairRange.)
	const range = (t: Side): readonly [number, number] => {
		const [lo, hi] = chairRange(t, kept);
		return [lo, Math.min(hi, chairs)];
	};
	const out = new Map<number, number>();
	const held: [Set<number>, Set<number>] = [new Set(), new Set()];
	const off = roster.filter((p) => !onFloor(p.pid));
	for (const p of off) {
		const k = home.get(p.pid)!;
		if (k < range(p.team)[1]) {
			out.set(p.pid, k);
			held[p.team].add(k);
		}
	}
	for (const p of off) {
		if (out.has(p.pid)) {
			continue;
		}
		const [lo, hi] = range(p.team);
		const k = pickChair(undefined, home.get(p.pid)!, held[p.team], hi, lo);
		if (k !== undefined) {
			out.set(p.pid, k);
			held[p.team].add(k);
		}
	}
	for (const p of roster) {
		const k = home.get(p.pid)!;
		if (onFloor(p.pid) && k < range(p.team)[1] && !held[p.team].has(k)) {
			out.set(p.pid, k);
		}
	}
	return out;
};

// THE BENCH IN THE PICTURE: each man's chair at a moment, read off the
// timeline's (or, a timeline with none - the warm-ups - who sits where with
// these men out on the floor: see firstChairs).
export type Chairs = {
	// His chair at t (none: he has none).
	at: (pid: number, t: number) => number | undefined;
	// Whether he moved chairs after a and up to b.
	moved: (pid: number, a: number, b: number) => boolean;
	// The men on a team, in roster order.
	men: [number[], number[]];
};
type Entry = { t: number; chair: number | undefined };
const made = new WeakMap<object, { key: string; chairs: Chairs }>();
export const chairsFor = (
	tl: { chairs?: ChairAt[]; staffChairs?: number },
	roster: readonly { pid: number; team: Side }[],
	onFloor: ReadonlySet<number>,
): Chairs => {
	const key = tl.chairs
		? ""
		: [...onFloor].sort((a, b) => a - b).join(",") + `|${roster.length}`;
	const had = made.get(tl);
	if (had && had.key === key) {
		return had.chairs;
	}
	const by = new Map<number, Entry[]>();
	if (tl.chairs) {
		for (const c of tl.chairs) {
			let list = by.get(c.pid);
			if (!list) {
				list = [];
				by.set(c.pid, list);
			}
			list.push({ t: c.t, chair: c.chair });
		}
		for (const list of by.values()) {
			list.sort((a, b) => a.t - b.t);
		}
	} else {
		for (const [pid, chair] of firstChairs(
			roster,
			(pid) => onFloor.has(pid),
			BENCH_SEATS,
			tl.staffChairs ?? 0,
		)) {
			by.set(pid, [{ t: FROM_THE_START, chair }]);
		}
	}
	const men: [number[], number[]] = [[], []];
	for (const p of roster) {
		men[p.team].push(p.pid);
	}
	const chairs: Chairs = {
		at: (pid, t) => {
			const list = by.get(pid);
			if (!list) {
				return undefined;
			}
			let chair: number | undefined;
			for (let i = 0; i < list.length; i++) {
				const e = list[i]!;
				if (e.t > t) {
					break;
				}
				chair = e.chair;
			}
			return chair;
		},
		moved: (pid, a, b) => (by.get(pid) ?? []).some((e) => e.t > a && e.t <= b),
		men,
	};
	made.set(tl, { key, chairs });
	return chairs;
};
