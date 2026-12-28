import {
	clockGameLines,
	clockGameWhen,
	type ClockGame,
} from "../../../../common/clockGame.ts";
import {
	clipLines,
	GARBAGE_W,
	isMade,
	LEVERAGE_W,
	weighPlays,
} from "../../../../common/recapReel.ts";
import { momentsOf } from "../../../../common/winProb.ts";
import { skippedIn } from "./coverage.ts";
import { fastAtIn } from "./evaluate.ts";
import type { KeySegment } from "./keyPlays.ts";
import { WARMUP_MS } from "./pregame.ts";
import type { PlayClock, PlayInput } from "./show.ts";
import { linesBetween, targetForCursor, type Beats } from "./timeline.ts";

// A GAME ON THE LEAGUE'S CLOCK, IN 3D. Auto play's real clock plays a game
// out in the time its day has for it (see common/clockGame.ts) - a minute of
// it in seven seconds, on a day of twenty minutes - and a minute of the 3D
// court's game takes about a minute to watch. So the picture is a reel: play
// after play, each the biggest there is time for, each one's shot going down
// the moment the league's clock gets to it. The header's score, the page's
// and the picture's are one game, and none of it is ever behind.
//
// THE SAME ON EVERY DEVICE, whenever it came in. What is shown is worked out
// from the play-by-play and the clock alone, all of it before anything is
// staged: which plays, and when each is on. The picture is then a matter of
// the time - never of what this device showed before, or how quickly it
// draws.
//
// PICKED ALL AT ONCE: of all the reels that keep up with the clock, the one
// whose plays weigh the most (each play the time it takes to see, at the
// time it happens, no two at once). A play weighs what it does in a recap -
// a dunk, a three, how much it moved who was going to win (see
// recapReel.ts) - and in a close finish every trip counts, a miss or a
// turnover as much as a basket, and may be shown shorter: so more of them
// are. A game long decided gets fewer, each on for longer.
//
// AT ITS OWN SPEED (ClockGame.speed, the schedule's pick): the picture plays
// that much faster, so a play takes that much less time to see and there is
// time for more of them.
//
// A LONG BREAK - halftime - is longer than what there is of it to watch: a
// look round the building as they go off, and then the two teams out warming
// up again, till the second half.
export type ClockPlay = {
	// Its line, and the first line shown with it.
	k: number;
	from: number;
	// When its line goes up (ms, the room's time), and how long before that
	// it is shown from, at the least, and after it to.
	at: number;
	lead: number;
	tail: number;
	w: number;
	close: boolean;
};
export type ClockReel = {
	plays: ClockPlay[];
	// The long breaks: when the teams are out warming up (ms, the room's time),
	// the period each is after, and how many of the game's events are in by
	// then.
	rests: { from: number; to: number; period: number; cursor: number }[];
	// How fast it plays, 1 at the least.
	speed: number;
};

// Into a play from this long before the first of its lines happens - the
// shot going up, the miss it was put back off, the steal - and this long
// after what came of it. (`QUICK`: in a close finish, where there would be no
// time for it otherwise.) All of these are the game's own time: at twice the
// speed, half of it to watch. But however fast, a cut takes a moment to see
// what it is to: no play is on for less than a quick one is at 1x.
const LEAD = 2600;
const TAIL = 1300;
const QUICK_LEAD = 1500;
const QUICK_TAIL = 800;
const SEEN_LEAST = QUICK_LEAD + QUICK_TAIL;
const QUICK_W = 0.8;
// (The most of what leads into one.)
const CHAIN_MOST = 6000;
// What each play has to be worth more than: a cut to it.
const CUT_W = 0.3;
// A close finish: within this many points in the last this many seconds, or
// overtime - and what each trip of it counts for on top.
const CLOSE_POINTS = 8;
const CLOSE_S = 180;
const CLOSE_W = 3;
// What comes of a trip that no recap would want: a miss, a turnover, the
// last of its free throws.
const TRIP_W = 0.4;
// The last seconds of a period: a look at the horn, in or not.
const HORN_S = 3;
const HORN_W = 3;
// The tip, and the end of it, whatever else there is.
const ALWAYS_W = 1000;
// The end of the game: on from its last play, if that was this near it.
const LAST_S = 8;
const END_MOST = 9000;

// A break this long is a long one, and they are out again this long into it.
const REST_LEAST = 30_000;
const REST_AFTER = 10_000;

// What ends a trip.
const ENDS_TRIP = /^(miss|blk|stl|tov|ft$)/;

type Opts = {
	numPeriods?: number;
	spread?: number;
	gid?: number;
	gender?: "male" | "female";
};
export const planClockReel = (
	game: ClockGame,
	events: any[],
	{ numPeriods = game.numPeriods, spread, gid, gender }: Opts = {},
): ClockReel => {
	const weighed = weighPlays(events, {
		numPeriods,
		...(spread === undefined ? {} : { spread }),
		...(gid === undefined ? {} : { gid }),
		...(gender === undefined ? {} : { gender }),
	});
	const lines = clockGameLines(game, events);
	const moments = momentsOf(events, {
		numPeriods,
		...(spread === undefined ? {} : { spread }),
	});
	const { speed } = game;
	const items: ClockPlay[] = [];
	// (`lead` and `tail` the game's own time, here: what they take to watch,
	// from here on.)
	const push = (play: ClockPlay) => {
		const tail = play.tail / speed;
		items.push({
			...play,
			lead: Math.max(play.lead / speed, SEEN_LEAST - tail),
			tail,
		});
	};
	const add = (play: ClockPlay) => {
		push(play);
		if (play.close) {
			const saved = LEAD - QUICK_LEAD;
			push({
				...play,
				lead: play.lead - saved,
				tail: QUICK_TAIL,
				w: play.w * QUICK_W,
			});
		}
	};
	const typeOf = (k: number): string => events[k].type;
	const clockOf = (k: number): number | undefined => {
		const c = events[k].clock;
		return typeof c === "number" && Number.isFinite(c) ? c : undefined;
	};
	let before = 0;
	let last: { k: number; from: number; chain: number } | undefined;
	for (const [n, line] of lines.entries()) {
		const k = line.cursor - 1;
		const at = clockGameWhen(game, line);
		const type = typeOf(k);
		const from = before;
		before = line.cursor;
		if (n === 0 || type === "gameOver") {
			// (The end from the last play of it, if that was near enough.)
			const over = type === "gameOver";
			const near = last && (clockOf(last.k) ?? Infinity) <= LAST_S;
			push({
				k,
				from: over && near ? last!.from : k,
				at,
				lead:
					over && near
						? Math.min(END_MOST, LEAD + last!.chain + clockOf(last!.k)! * 1000)
						: LEAD,
				tail: over ? Infinity : TAIL,
				w: ALWAYS_W,
				close: false,
			});
			continue;
		}
		if (!isMade(type) && !ENDS_TRIP.test(type) && type !== "missFt") {
			continue;
		}
		// (Of a trip's free throws, the last; a shot blocked, the block.)
		const next = lines[n + 1];
		const nextType = next && typeOf(next.cursor - 1);
		if (/^(ft|missFt)$/.test(type) && /^(ft|missFt)$/.test(nextType ?? "")) {
			continue;
		}
		const st = moments[from]!;
		const then = moments[line.cursor] ?? moments.at(-1)!;
		const play = weighed.get(k);
		const swing =
			Number.isFinite(st.p0) && Number.isFinite(then.p0)
				? Math.abs(then.p0 - st.p0)
				: 0;
		let w = play?.w ?? TRIP_W + swing * LEVERAGE_W;
		if (play === undefined && st.period >= numPeriods) {
			const sure = Math.max(st.p0, 1 - st.p0);
			if (sure >= 0.99) {
				w *= GARBAGE_W;
			}
		}
		const close =
			st.period >= numPeriods &&
			st.clock <= CLOSE_S &&
			Math.abs(st.score[0] - st.score[1]) <= CLOSE_POINTS;
		if (close) {
			w += CLOSE_W;
		}
		const clock = clockOf(k);
		if (clock !== undefined && clock <= HORN_S && !play) {
			w += HORN_W;
		}
		// What leads into it: as long as its lines are apart on the clock.
		const first = clipLines(events, k)[0]!;
		const firstClock = clockOf(first);
		const chain =
			first < k && firstClock !== undefined && clock !== undefined
				? Math.min(CHAIN_MOST, Math.max(0, firstClock - clock) * 1000)
				: 0;
		last = { k, from: first, chain };
		add({
			k,
			from: first,
			at,
			lead: LEAD + chain,
			tail: TAIL,
			w: w - CUT_W,
			close,
		});
	}
	const plays = mostOf(items);
	const rests: ClockReel["rests"] = [];
	for (const [n, { endsAt }] of game.periods.entries()) {
		const next = game.periods[n + 1];
		if (next && next.startsAt - endsAt >= REST_LEAST) {
			const on = plays.find((play) => play.at >= next.startsAt);
			rests.push({
				from: endsAt + REST_AFTER,
				to: on ? on.at - on.lead : next.startsAt,
				period: n + 1,
				cursor: lines.findLast((line) => line.period <= n)?.cursor ?? 0,
			});
		}
	}
	return { plays, rests, speed };
};

// Of `items`, each on from `at - lead` to `at + tail`: those that together
// weigh the most, no two on at once.
const mostOf = (items: ClockPlay[]): ClockPlay[] => {
	const list = items
		.filter((x) => x.w > 0)
		.toSorted((a, b) => a.at + a.tail - (b.at + b.tail) || a.k - b.k);
	const ends = list.map((x) => x.at + x.tail);
	const best = [0];
	// (How many of them are over by the time each is on.)
	const free: number[] = [];
	for (const [i, x] of list.entries()) {
		let lo = 0;
		let hi = i;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (ends[mid]! <= x.at - x.lead) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		free.push(lo);
		best.push(Math.max(best[i]!, best[lo]! + x.w));
	}
	const out: ClockPlay[] = [];
	for (let i = list.length; i > 0;) {
		if (best[i] === best[i - 1]) {
			i -= 1;
		} else {
			out.push(list[i - 1]!);
			i = free[i - 1]!;
		}
	}
	return out.reverse();
};

// ON THE TIMELINE. Between one play's shot and the next there is so much
// time, and so much game: near enough the same, and the picture goes
// straight on from one to the other, a little quicker than life if need be;
// more game than that, and it stays with the one till it is over and cuts to
// the next one's lead-in. Time to spare, and the dead time (run through fast,
// watched at the game's own pace) takes as long as there is for it. (At a
// speed over that, no quicker than the speed.)
const RATE_MOST = 1.4;
// (The next one's lead-in, with time to spare: this long at most, of the
// game's own time, and the rest of it the play before's.)
const LEAD_MOST = 7000;
// (A lead-in the staged game begins in the middle of: this much of it - the
// game's own time too - or it is left out.)
const LEAD_LEAST = 1000;

// A stretch of it: from `t0` on the timeline at `startsAt` (ms, the room's
// time) to `t1` at `endsAt`, along `marks`. `rest`: a long break, on the
// warm-ups instead - their own time - and the period it's after. `over`: the end of the game, held on.
export type ClockSegment = KeySegment & {
	startsAt: number;
	endsAt: number;
	marks: { at: number; t: number }[];
	rest?: { period: number };
	over?: true;
};

const STEP = 40;
// How far on, or back (`ms` below 0), the picture is from `t` after `ms` of
// watching at `speed`: the dead time run through fast (see evaluate.ts
// fastAt).
// (`skips`: what is cut past, no time at all - see coverage.ts.)
type Spans = readonly (readonly [number, number])[];
const along = (
	fast: [number, number][],
	skips: Spans,
	speed: number,
	t: number,
	ms: number,
	marks: (ms: number, t: number) => void,
) => {
	const dir = ms < 0 ? -1 : 1;
	const most = Math.abs(ms);
	let at = t;
	for (let gone = 0; gone < most;) {
		const step = Math.min(STEP / speed, most - gone);
		at += dir * step * speed * fastAtIn(fast, at + dir);
		gone += step;
		const past = skips.find(([a, b]) => at > a && at < b);
		if (past) {
			marks(dir * gone, dir > 0 ? past[0] : past[1]);
			at = dir > 0 ? past[1] : past[0];
		}
		marks(dir * gone, at);
	}
};
// The picture from `t0` to `t1` in `time` (ms) - undefined: more game than
// that, however it is hurried. The dead time first, as fast as it is run
// through at the most and at life's own pace at the least; then all of it.
// (`speed`: life's pace is that much quicker, all through.)
const through = (
	fast: [number, number][],
	skips: Spans,
	speed: number,
	t0: number,
	t1: number,
	time: number,
	hurry = Math.max(1, RATE_MOST / speed),
): { ms: number; t: number }[] | undefined => {
	const paces: number[] = [];
	const stepAt = (i: number) => Math.min(STEP, t1 - t0 - i * STEP);
	let least = 0;
	for (let t = t0; t < t1; t += STEP) {
		const f = skips.some(([a, b]) => t >= a && t < b)
			? Infinity
			: fastAtIn(fast, t);
		least += stepAt(paces.length) / (f * speed);
		paces.push(f);
		if (least > time * hurry) {
			return undefined;
		}
	}
	// (`of` 1: the dead time as fast as it goes; 0: at life's pace.)
	const msOf = (i: number, f: number, of: number) =>
		f === Infinity ? 0 : stepAt(i) / (speed * (1 + (f - 1) * of));
	const taking = (of: number) => {
		let ms = 0;
		for (const [i, f] of paces.entries()) {
			ms += msOf(i, f, of);
		}
		return ms;
	};
	let of = 1;
	if (least < time) {
		of = 0;
		if (t1 - t0 > time * speed) {
			let lo = 0;
			let hi = 1;
			for (let n = 0; n < 20; n++) {
				of = (lo + hi) / 2;
				if (taking(of) < time) {
					hi = of;
				} else {
					lo = of;
				}
			}
		}
	}
	const scale = time / Math.max(1e-6, taking(of));
	const out: { ms: number; t: number }[] = [];
	let ms = 0;
	for (const [i, f] of paces.entries()) {
		ms += msOf(i, f, of) * scale;
		out.push({ ms, t: Math.min(t1, t0 + (i + 1) * STEP) });
	}
	return out;
};

export type ClockTimeline = Beats & {
	fast: [number, number][];
	// (From where the game is staged, one staged from a part of it on: see
	// parts.ts stagedSpan.)
	from?: number;
	fresh?: number;
	// (And to: none, all of it.)
	upTo?: number;
	// (Between one period and the next, nothing: see parts.ts's EACH PERIOD
	// BEGINS AFRESH.)
	gaps?: readonly (readonly [number, number])[];
	// (And what of a dead ball is cut past: see coverage.ts.)
	skips?: Spans;
};
export const clockSegments = (
	{ plays, rests, speed }: ClockReel,
	tl: ClockTimeline | undefined,
	eventsLength: number,
): ClockSegment[] => {
	const out: ClockSegment[] = rests.map(({ from, to, period, cursor }) => ({
		t0: 0,
		t1: to - from,
		cursor,
		close: false,
		startsAt: from,
		endsAt: to,
		marks: [
			{ at: from, t: 0 },
			{ at: to, t: to - from },
		],
		rest: { period },
	}));
	if (!tl) {
		return out;
	}
	const { fast, beats, gaps = [], skips = [] } = tl;
	const start = tl.from ?? tl.fresh ?? beats[0]?.preStart ?? 0;
	// (The stretch the picture can be run through from `t`, on and back.)
	const startOf = (t: number) =>
		Math.max(start, gaps.findLast(([, b]) => b <= t)?.[1] ?? start);
	const endOf = (t: number) =>
		Math.min(tl.end, gaps.find(([a]) => a >= t)?.[0] ?? tl.end);
	const beatOf = new Map(beats.map((b, n) => [b.i, n]));
	// Where each is on the timeline: those staged, what leads into each of
	// them too.
	const at = plays.map((play) => {
		const n = beatOf.get(play.k);
		const t = n === undefined ? undefined : beats[n]!.actionStart;
		return t !== undefined && beatOf.has(play.from) && t > start
			? t
			: undefined;
	});
	let marks: ClockSegment["marks"] = [];
	let close = false;
	const mark = (ms: number, t: number) => {
		const a = marks.at(-2);
		const b = marks.at(-1);
		// (On at the same pace: the one before carried on.)
		if (
			a &&
			b &&
			Math.abs((t - b.t) * (b.at - a.at) - (b.t - a.t) * (ms - b.at)) < 1e-3
		) {
			b.at = ms;
			b.t = t;
		} else if (a && b && ms === b.at && a.at === b.at) {
			// (Cut past: straight on to its other end.)
			b.t = Math.max(b.t, t);
		} else if (!b || ms > b.at || (ms === b.at && t > b.t)) {
			marks.push({ at: ms, t });
		}
	};
	// Into the play at `t` as it goes up at `ms`, from `lead` before - or
	// from where the staged game begins. Not enough of it: left out.
	const begin = (ms: number, t: number, lead: number): boolean => {
		const back: ClockSegment["marks"] = [{ at: ms, t }];
		const least = startOf(t);
		along(fast, skips, speed, t, -lead, (d, x) => {
			if (x >= least) {
				back.push({ at: ms + d, t: x });
			}
		});
		marks = [];
		if (ms - back.at(-1)!.at + 1 < Math.min(lead, LEAD_LEAST / speed)) {
			return false;
		}
		for (const m of back.toReversed()) {
			mark(m.at, m.t);
		}
		return true;
	};
	const end = (over = false) => {
		const { t: t0, at: startsAt } = marks[0]!;
		const { t: t1, at: endsAt } = marks.at(-1)!;
		const k = beats.findIndex((b) => b.actionStart >= t0);
		out.push({
			t0,
			t1,
			cursor: k < 0 ? eventsLength : k === 0 ? 0 : beats[k - 1]!.i + 1,
			close,
			startsAt,
			endsAt,
			marks,
			...(over ? { over: true as const } : {}),
		});
		marks = [];
		close = false;
	};
	for (const [n, play] of plays.entries()) {
		const t = at[n];
		if (t === undefined) {
			continue;
		}
		if (marks.length === 0 && !begin(play.at, t, play.lead)) {
			continue;
		}
		close ||= play.close;
		const next = plays[n + 1];
		if (!next) {
			// The end of the game, and on to the end of its picture.
			along(fast, skips, speed, t, 2 * Math.max(0, tl.end - t), (ms, x) => {
				if (x <= tl.end) {
					mark(play.at + ms, x);
				}
			});
			end(true);
			break;
		}
		const onward = (ms: number, to = endOf(t)) => {
			along(fast, skips, speed, t, ms, (d, x) => {
				if (x <= to) {
					mark(play.at + d, x);
				}
			});
		};
		// A long break next: to the end of what there is of it, by the time
		// they are out again.
		const rest = rests.find((x) => x.from >= play.at && x.to <= next.at);
		if (rest) {
			const i = beatOf.get(play.k)!;
			const horn = beats.findIndex((b, m) => m > i && b.type === "endOfPeriod");
			const to = Math.min(endOf(t), beats[horn + 1]?.actionStart ?? Infinity);
			const time = rest.from - play.at;
			const steps =
				horn < 0 ? undefined : through(fast, skips, speed, t, to, time, 1);
			if (steps) {
				for (const m of steps) {
					mark(play.at + m.ms, m.t);
				}
			} else {
				onward(time, to);
			}
			end();
			continue;
		}
		const nextT = at[n + 1];
		if (nextT === undefined) {
			// As far as it is staged: this one, till it is over.
			onward(play.tail);
			end();
			continue;
		}
		const time = next.at - play.at;
		const steps =
			endOf(t) < nextT
				? undefined
				: through(fast, skips, speed, t, nextT, time);
		if (steps) {
			for (const m of steps) {
				mark(play.at + m.ms, m.t);
			}
			continue;
		}
		const spare = Math.max(0, time - play.tail - next.lead);
		const lead =
			next.lead + Math.min(spare, Math.max(0, LEAD_MOST / speed - next.lead));
		onward(time - lead);
		end();
		begin(next.at, nextT, lead);
	}
	return out.sort((a, b) => a.startsAt - b.startsAt);
};

// (The last mark at or before `now`, by binary search.)
const lastAt = <T>(list: readonly T[], at: (x: T) => number, now: number) => {
	let lo = 0;
	let hi = list.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (at(list[mid]!) <= now) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo - 1;
};
// Where the picture is at `now` (the room's time): its stretch, where on the
// timeline, and how fast along it (ms of it to a ms). Undefined: not begun
// yet, or what is on then not staged.
export const clockReelAt = (
	list: readonly ClockSegment[],
	now: number,
): { seg: ClockSegment; t: number; rate: number } | undefined => {
	const seg = list[lastAt(list, (x) => x.startsAt, now)];
	if (!seg || (now >= seg.endsAt && !seg.over)) {
		return undefined;
	}
	const { marks } = seg;
	const i = lastAt(marks, (x) => x.at, now);
	const a = marks[i]!;
	const b = marks[i + 1];
	const rate = b ? (b.t - a.t) / (b.at - a.at) : 0;
	return { seg, t: a.t + (now - a.at) * rate, rate };
};

// How long what there is of it lasts from `now`, ms.
export const clockReelLeft = (
	list: readonly ClockSegment[],
	now: number,
): number => {
	const last = list.at(-1);
	return !last ? 0 : last.over ? Infinity : Math.max(0, last.endsAt - now);
};

// WHAT IS ON NEXT, once what is on at `now` is over: the moment of the game it
// is then, and when - on a further picture of the game (`on`: its list), if it
// is gone on into there. (Only as far as it was staged, what is on goes on
// where it was, on that one.)
export const clockReelNext = (
	list: readonly ClockSegment[],
	now: number,
	on = list,
): { seg: ClockSegment; t: number; at: number } | undefined => {
	const k = lastAt(list, (x) => x.startsAt, now);
	const seg = list[k];
	const up = !!seg && (now < seg.endsAt || !!seg.over);
	if (up && seg.over) {
		return undefined;
	}
	const at = up ? Math.min(seg.endsAt, list[k + 1]?.startsAt ?? Infinity) : now;
	const there = clockReelAt(on, at);
	if (there) {
		return { seg: there.seg, t: there.t, at };
	}
	const next = on.find((x) => x.startsAt > at);
	return next && { seg: next, t: next.t0, at: next.startsAt };
};

// WHAT IS CUT PAST NEXT in the middle of a stretch (what is not seen of a dead
// ball - see coverage.ts): when, and the moment of the game on the other side.
export const clockPast = (
	{ marks }: ClockSegment,
	now: number,
): { t: number; at: number } | undefined => {
	for (
		let i = Math.max(
			1,
			lastAt(marks, (x) => x.at, now),
		);
		;
		i++
	) {
		const a = marks[i];
		const b = marks[i + 1];
		if (!a || !b) {
			return undefined;
		}
		if (a.at > now && b.at === a.at && b.t > a.t) {
			return { t: b.t, at: a.at };
		}
	}
};

// WHAT IS ON NEXT, AND ON WHICH PICTURE OF THE GAME: the one there is (`list`),
// as long as it has all of that just as the next part of the game has
// (`further`), before the two part ways (`upTo`) - or, not so, that one
// (`onward`). (A part comes in every play or two as the rest of the game is
// built. Gone on into at the next cut each time, that was a new picture of the
// game with nothing about anybody in it worked out yet, and what had been worked
// out for the next play thrown away with the old - for the very same play.)
export const clockReelOn = (
	list: readonly ClockSegment[],
	now: number,
	further: readonly ClockSegment[] | undefined,
	upTo: number,
): { next: ReturnType<typeof clockReelNext>; onward: boolean } => {
	const next = clockReelNext(list, now);
	if (!further) {
		return { next, onward: false };
	}
	const there = clockReelNext(list, now, further);
	const stays =
		!!next && next.at === there?.at && wholeOn(next.seg, further, upTo);
	return stays ? { next, onward: false } : { next: there, onward: true };
};
export const wholeOn = (
	seg: ClockSegment,
	further: readonly ClockSegment[],
	upTo: number,
): boolean =>
	seg.t1 <= upTo &&
	further.some(
		(x) =>
			x.startsAt === seg.startsAt &&
			x.endsAt === seg.endsAt &&
			x.t0 === seg.t0 &&
			x.t1 === seg.t1,
	);

// NOT COME IN ON AS IT ENDS. A play is on for some four seconds, and a phone
// takes three to make its first picture ready: made ready on the play that was
// on as that began, it was up for the last moment of it, or not at all, and cut
// to the next with nothing of that one ready (Alex's iPhone, 2026-12-28: two
// games of a night, 19 and 22 frames a second for their first ten seconds, one
// picture two thirds of a second). So one not on yet with less than this of it
// to see, `making` ms from now, is left for the next, if that is near.
const SEE_LEAST_MS = 1500;
const NEXT_NEAR_MS = 4000;
const nearlyOver = (
	list: readonly ClockSegment[],
	seg: ClockSegment,
	room: number,
	making: number,
): boolean => {
	if (seg.over || seg.rest || seg.endsAt - room >= making + SEE_LEAST_MS) {
		return false;
	}
	const next = list[list.indexOf(seg) + 1];
	return !!next && !next.rest && next.startsAt - seg.endsAt <= NEXT_NEAR_MS;
};

// THE PICTURE'S CLOCK, frame by frame, on the league's (in place of show.ts
// stepShow, which runs it on from the frame before): where the reel is at
// `room` (the room's time as of this frame), wherever it was before. The
// page is taken along with it - each line as the picture gets to it, or on
// to where a cut goes.
//
// (A step off by less than this, put right over the frames after it rather
// than jumped: the next part of the game in, say, and the picture gone on
// into it from the end of the one before a little sooner than it will have
// been.)
const EASE_MOST = 1500;
export type ClockStep = {
	dt: number;
	rate: number;
	// (Undefined: nothing of it to show now.)
	seg: ClockSegment | undefined;
};
export const stepClock = (
	s: Pick<
		PlayClock,
		| "t"
		| "last"
		| "pace"
		| "paceAt"
		| "snapCam"
		| "keyDip"
		| "keyHold"
		| "jumpTo"
		| "readyFor"
	> & { clockAt?: number },
	p: Pick<PlayInput, "cursor" | "eventsLength" | "onReady" | "onJump">,
	list: readonly ClockSegment[],
	tl: (Beats & { skips?: Spans }) | undefined,
	now: number,
	room: number,
	leads: boolean,
	making?: number,
): ClockStep => {
	const dt = s.last === undefined ? 0 : Math.min(100, now - s.last);
	s.last = now;
	if (s.jumpTo >= 0 && p.cursor >= s.jumpTo) {
		s.jumpTo = -1;
	}
	let on = clockReelAt(list, room);
	if (
		on &&
		(making !== undefined || s.clockAt !== on.seg.startsAt) &&
		nearlyOver(list, on.seg, room, making ?? 0)
	) {
		on = undefined;
	}
	if (!on) {
		s.clockAt = undefined;
		s.keyHold = now;
		// (Black meanwhile - at where it comes up next, got ready there.)
		const next = list.find((x) => !x.rest && x.startsAt > room);
		if (tl && next) {
			s.t = next.t0;
		}
		return { dt, rate: 1, seg: undefined };
	}
	const { seg } = on;
	const t = seg.rest ? on.t % WARMUP_MS : on.t;
	const off = t - s.t;
	const cut =
		s.clockAt !== seg.startsAt || Math.abs(off) > EASE_MOST + dt * on.rate;
	if (s.clockAt === seg.startsAt && skippedIn(tl?.skips, s.t, t)) {
		// (Past what is not seen of a dead ball: a straight cut.)
		s.t = t;
		s.snapCam = true;
	} else if (cut) {
		s.clockAt = seg.startsAt;
		s.t = t;
		s.snapCam = true;
		s.keyDip = now;
		s.keyHold = -Infinity;
	} else {
		const step = dt * on.rate;
		s.t += Math.min(Math.max(off, step / 2), step * 2);
	}
	s.pace = on.rate;
	s.paceAt = -1;
	// The page along with it: the next line as the picture gets to it - or,
	// more than one of them gone by, on past them all. (Not before the page
	// has it up - `leads`: till then the page goes by the clock itself.) On a
	// long break, all there was before it: come in on then, it has none of
	// them yet.
	if (!leads) {
		s.jumpTo = -1;
		s.readyFor = -1;
	} else if (seg.rest) {
		if (s.jumpTo < 0 && p.cursor < seg.cursor && p.onJump) {
			s.jumpTo = seg.cursor;
			p.onJump(seg.cursor);
		}
	} else if (
		tl &&
		s.jumpTo < 0 &&
		p.cursor < p.eventsLength &&
		s.t >= targetForCursor(tl, p.cursor)
	) {
		const by = tl.beats.findLast((x) => x.actionStart <= s.t);
		const to = by ? by.i + 1 : 0;
		if (linesBetween(tl, p.cursor, to) > 1 && p.onJump) {
			s.jumpTo = to;
			p.onJump(to);
		} else if (s.readyFor !== p.cursor) {
			s.readyFor = p.cursor;
			p.onReady();
		}
	}
	return { dt, rate: on.rate, seg };
};
