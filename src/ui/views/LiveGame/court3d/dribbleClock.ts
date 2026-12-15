import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { DOWN, MOVE_BALL, type DribbleMove, type Hand } from "./poses.ts";

type Timeline = Pick<CourtTimeline, "tracks" | "ball" | "end">;

// The director can still edit its list while planning a possession.
// beatsAt and beatTime read fresh data there. Playback indexes each run
// on demand, scoped to the actual list so replay slices never share clocks.
// Bounces a second on a dribble, unless a piece of it says otherwise (see
// beatsAt): one steady beat through it, walking or driving, so the ball never
// skips a bounce when he starts or stops.
export const DRIBBLE_RATE = 2.1;
// A crossover's bounces, quicker: low and hand to hand.
export const CROSS_RATE = 3.2;
export const lastT0 = (list: readonly { t0: number }[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t0 <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};
type Bounce = {
	hand: Hand;
	lift: number;
	// How far through this bounce (0 the ball at the top, in his hand), and
	// when it was at the top.
	ph: number;
	top: number;
	// The hand it left, and the hand it comes up to.
	from: Hand;
	to: Hand;
	// The first bounce out of his hands, from holding it.
	first: boolean;
	// Where in the ball's path his dribble starts, and when.
	start: number;
	origin: number;
};
// HIS DRIBBLE'S BEAT. Each piece of a dribble has its own bounces a second -
// stood or walking it up easy, slower; driving or with his man up on him,
// quicker (see dribbleRate in director.ts) - but one man's dribbles back to
// back keep one beat: the next piece takes over at the beat the last had
// got to, not starting the bounce over. The director lays out his moves on
// the beat this keeps, and what is drawn follows it.
export const rateOf = (s: BallSeg | undefined): number =>
	(s?.kind === "hold" && s.rate) || DRIBBLE_RATE;
const dribblingBy = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid && s.style === "dribble";
// The first piece of the run of his dribble the piece at `i` is in.
export const dribbleStart = (ball: readonly BallSeg[], i: number): number => {
	const s = ball[i];
	if (s?.kind !== "hold") {
		return i;
	}
	let j = i;
	while (j > 0 && dribblingBy(ball[j - 1], s.pid)) {
		j--;
	}
	return j;
};
// The pieces of the beat of the run of his dribble beginning at `start`:
// from when (t), how many bounces in (n), how many a second (r). A piece of
// his dribble at another rate takes over at the next top of the bounce it
// comes in on - not quicker or slower through the rest of that one - and
// two of them in one bounce, the later. (One that says so at the next time
// the ball hits the floor instead, DOWN of the way on: see BallSeg's
// `floor`.)
type BeatPiece = { t: number; n: number; r: number };
const beatPieces = (ball: readonly BallSeg[], start: number): BeatPiece[] => {
	const first = ball[start];
	if (first?.kind !== "hold") {
		return [{ t: 0, n: 0, r: DRIBBLE_RATE }];
	}
	const out: BeatPiece[] = [{ t: first.t0, n: 0, r: rateOf(first) }];
	for (let j = start + 1; j < ball.length; j++) {
		const s = ball[j]!;
		if (!dribblingBy(s, first.pid)) {
			break;
		}
		const r = rateOf(s);
		const last = out.at(-1)!;
		if (s.t0 < last.t) {
			last.r = r;
			continue;
		}
		if (r === last.r) {
			continue;
		}
		const off = s.kind === "hold" && s.floor ? DOWN : 0;
		const k =
			Math.ceil(last.n + ((s.t0 - last.t) / 1000) * last.r - off - 1e-6) + off;
		out.push({ t: last.t + ((k - last.n) / last.r) * 1000, n: k, r });
	}
	return out;
};
// A replay can seek in either direction. Find the last change in effect
// by game time or beat number, including coincident changes.
const pieceAt = (pieces: BeatPiece[], field: "t" | "n", value: number) => {
	let lo = 0;
	let hi = pieces.length;
	while (lo + 1 < hi) {
		const mid = (lo + hi) >>> 1;
		if (pieces[mid]![field] <= value) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return pieces[lo]!;
};
const nAt = (pieces: BeatPiece[], t: number): number => {
	const p = pieceAt(pieces, "t", t);
	return p.n + ((t - p.t) / 1000) * p.r;
};
const tAt = (pieces: BeatPiece[], n: number): number => {
	const p = pieceAt(pieces, "n", n);
	return p.t + ((n - p.n) / p.r) * 1000;
};
// A scheduling decision can probe several future tops before editing
// the possession. Reuse one snapshot until the next edit.
export const beatClock = (ball: readonly BallSeg[], start: number) => {
	const pieces = beatPieces(ball, start);
	return {
		beatsAt: (t: number) => nAt(pieces, t),
		timeAt: (n: number) => tAt(pieces, n),
	};
};
// How many bounces into the run of his dribble beginning at `start` he is
// at t (on at its last rate past the end of it) - and when he is `n` in.
// (The ball's pieces as they are now: laid out still, nothing kept.)
export const beatsAt = (
	ball: readonly BallSeg[],
	start: number,
	t: number,
): number => nAt(beatPieces(ball, start), t);
export const beatTime = (
	ball: readonly BallSeg[],
	start: number,
	n: number,
): number => tAt(beatPieces(ball, start), n);
// HOW HIGH EACH BOUNCE COMES UP, by how long it takes from the floor to
// the floor round it: one that runs long of those either side of it comes
// up that much higher (feet a second), a quick one lower - eased from the
// top he is on to the next as his hand goes down and back up. (NBA
// tracking, 17 games: a bounce 0.1 s longer, its top 0.24 ft higher, his
// room and pace the same - 2.0 on our shorter men. Each bounce of a
// handler's runs its own length, round his beat: see beatOnFloor in
// stepper.ts.)
const LIFT_BY = 2;
const LIFT_ROUND = 3;
const gapIn = (beat: BeatPiece[], n: number): number =>
	1 / pieceAt(beat, "n", n + 1e-6).r;
const longBy = (beat: BeatPiece[], n: number): number => {
	let sum = 0;
	for (let i = -LIFT_ROUND; i <= LIFT_ROUND; i++) {
		sum += Math.log(gapIn(beat, n + i));
	}
	return gapIn(beat, n) - Math.exp(sum / (2 * LIFT_ROUND + 1));
};

// The phase and its inverse use the same piece boundaries. Lift belongs
// to the top of a bounce, so compute the seven-beat neighborhood once.
type Anchor = { top: number; hand: Hand | undefined; lift: number };
type Run = { start: number; pieces: BeatPiece[]; anchors: Map<number, Anchor> };
const runs = new WeakMap<readonly BallSeg[], Map<number, Run>>();
const runOf = (ball: readonly BallSeg[], i: number): Run => {
	let index = runs.get(ball);
	if (!index) {
		index = new Map();
		runs.set(ball, index);
	}
	const found = index.get(i);
	if (found) {
		return found;
	}
	const start = dribbleStart(ball, i);
	const run = {
		start,
		pieces: beatPieces(ball, start),
		anchors: new Map<number, Anchor>(),
	};
	const first = ball[start];
	if (first?.kind === "hold") {
		for (let j = start; dribblingBy(ball[j], first.pid); j++) {
			index.set(j, run);
		}
	}
	return run;
};
// Neighboring bounces share their top. Cache only what is fixed on the
// timeline, never a player's sampled pose or a frame-dependent result.
const anchorAt = (
	run: Run,
	k: number,
	ball: readonly BallSeg[],
	pid: number,
) => {
	const old = run.anchors.get(k);
	if (old) {
		return old;
	}
	const top = tAt(run.pieces, k);
	// The next hand can take ownership a fraction of a millisecond late.
	const seg = ball[Math.max(0, lastT0(ball, top + 1))];
	const hand =
		seg?.kind === "hold" && seg.pid === pid && seg.style !== "hold"
			? (seg.hand ?? "R")
			: undefined;
	// A crossover keeps its own beat and comes up with no lift for how long
	// its bounce runs, so the top it shares with his dribble either side of
	// it - the last before it, the first after it - has none either: his
	// hand and the ball at the same height on both sides of the change.
	const crossing = (s: BallSeg | undefined) =>
		s?.kind === "hold" && s.pid === pid && s.style === "cross";
	const lift =
		run.pieces.length === 1 ||
		crossing(seg) ||
		(k === 0 && crossing(ball[run.start - 1]))
			? 0
			: longBy(run.pieces, k);
	const anchor = { top, hand, lift };
	run.anchors.set(k, anchor);
	return anchor;
};
export const bounceOf = (tl: Timeline, i: number, t: number): Bounce => {
	const seg = tl.ball[i]!;
	const pid = seg.kind === "hold" ? seg.pid : -1;
	const run = runOf(tl.ball, i);
	const j = run.start;
	const origin = tl.ball[j]!.t0;
	const beat = run.pieces;
	const b = nAt(beat, Math.max(origin, t)) + 1e-9;
	const k = Math.floor(b);
	const current = anchorAt(run, k, tl.ball, pid);
	const next = anchorAt(run, k + 1, tl.ball, pid);
	const from =
		current.hand ??
		anchorAt(run, k - 1, tl.ball, pid).hand ??
		(seg.kind === "hold" ? seg.hand : undefined) ??
		"R";
	const before = j > 0 ? tl.ball[j - 1] : undefined;
	const ph = Math.min(1, b - k);
	const to = next.hand ?? from;
	const h = current.lift;
	return {
		ph,
		hand: ph < DOWN ? from : to,
		lift: LIFT_BY * (h + (next.lift - h) * ph * ph * (3 - 2 * ph)),
		top: current.top,
		from,
		to,
		start: j,
		origin,
		// Held, or just caught.
		first:
			k === 0 &&
			((before?.kind === "hold" &&
				before.pid === pid &&
				before.style === "hold") ||
				(before?.kind === "fly" &&
					"pid" in before.to &&
					before.to.pid === pid)),
	};
};

export const otherHand = (h: Hand): Hand => (h === "R" ? "L" : "R");

// Through a crossover: which bounce, how far through it, and the hand it
// left - each bounce the other hand from the one before.
// (Each its own pace, if it says: see keepDribbling in director.ts.)
export const crossMs = (seg: { rate?: number }) =>
	1000 / (seg.rate ?? CROSS_RATE);

export type CrossSegment = Extract<BallSeg, { kind: "hold" }>;
type Moving = (tr: Track, t: number) => boolean;
const probes = [0.02, 0.25, 0.5, 0.75, 0.95];
type CrossCycle = {
	still: boolean;
	move: DribbleMove;
	from: Hand;
	to: Hand;
	impact: number;
};
const cycles = new WeakMap<
	Timeline,
	WeakMap<CrossSegment, Map<number, CrossCycle>>
>();
const cycleAt = (
	tl: Timeline,
	seg: CrossSegment,
	k: number,
	moving: Moving,
): CrossCycle => {
	let bySegment = cycles.get(tl);
	if (!bySegment) {
		bySegment = new WeakMap();
		cycles.set(tl, bySegment);
	}
	let byBeat = bySegment.get(seg);
	if (!byBeat) {
		byBeat = new Map();
		bySegment.set(seg, byBeat);
	}
	const had = byBeat.get(k);
	if (had) {
		return had;
	}
	const tr = tl.tracks.get(seg.pid);
	const ms = crossMs(seg);
	const still = !tr || probes.every((u) => !moving(tr, seg.t0 + (k + u) * ms));
	const move = still ? (seg.move ?? "front") : "front";
	const from = k % 2 ? otherHand(seg.hand ?? "R") : (seg.hand ?? "R");
	const impact = seg.t0 + (k + MOVE_BALL[move].down) * ms;
	const cycle = { from, to: otherHand(from), move, still, impact };
	byBeat.set(k, cycle);
	return cycle;
};
export const crossSample = (
	tl: Timeline,
	seg: CrossSegment,
	t: number,
	moving: Moving,
) => {
	const b = (t - seg.t0) / crossMs(seg);
	const k = Math.floor(b);
	const cycle = cycleAt(tl, seg, k, moving);
	return {
		...cycle,
		ph: b - k,
		hand: t < cycle.impact ? cycle.from : cycle.to,
	};
};
export type ContactSink = (
	pid: number,
	time: number,
	style: "dribble" | "cross",
) => void;
// Walk the same clock in event order for audio. Each interval is half-open:
// a pickup exactly at contact owns the ball and cancels that bounce.
export const eachContact = (
	tl: Timeline,
	moving: Moving,
	emit: ContactSink,
) => {
	const ball = tl.ball;
	for (let i = 0; i < ball.length; i++) {
		const seg = ball[i]!;
		if (seg.kind !== "hold" || seg.style === "hold") {
			continue;
		}
		const style = seg.style;
		const run = style === "dribble" ? runOf(ball, i) : undefined;
		if (run) {
			while (dribblingBy(ball[i + 1], seg.pid)) {
				i++;
			}
		}
		const end = ball[i + 1]?.t0 ?? tl.end;
		for (let k = 0; k < 4000; k++) {
			if (!run && seg.t0 + k * crossMs(seg) >= end) {
				break;
			}
			const t = run
				? tAt(run.pieces, k + DOWN)
				: cycleAt(tl, seg, k, moving).impact;
			if (!(t < end)) {
				break;
			}
			if (t >= seg.t0) {
				emit(seg.pid, t, style);
			}
		}
	}
};
