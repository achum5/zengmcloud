import {
	advanceLead,
	agrees,
	FOLLOW_BEHIND,
	cutTo,
	dueChecks,
	followRate,
	followStep,
	noteShown,
	type Follow,
	type FollowReport,
	type Shown,
} from "./follow.ts";
import type { Through } from "./between.ts";
import { type KeySegment, reelOver, segmentAt } from "./keyPlays.ts";
import {
	linesBetween,
	snapForCursor,
	targetForCursor,
	type Beats,
} from "./timeline.ts";

// THE SHOW'S CLOCK, frame by frame, for any sport (see court3d/playback.ts,
// field3d/playback.ts): how far along the timeline the picture is, run on
// toward the page's cursor - fast through the dead stretches, a big play
// shown again, the plays a reel of key plays leaves out cut past - and,
// watching along with another device's picture, kept a steady moment behind
// it (see follow.ts).

// What a sport's timeline says about how it is shown (see courtShow,
// fieldShow).
export type Show<R extends Replay = Replay> = {
	// How many times real time the game runs at t (1: real time; more
	// through the dead stretches - see the court's fastAt).
	fastAt: (t: number) => number;
	// The moments the picture cuts (ascending): the camera starts fresh on
	// the other side.
	cuts: number[];
	// The plays shown again (ascending by `cue`): the moment the game stops
	// for it, and the replay.
	replays: { cue: number; replay: () => R }[];
	// How many times real time a replay plays at.
	replaySpeed: number;
	// The wipe into a replay coming never starts further back than this
	// (game ms) before it - not back over the play itself.
	stingMost?: number;
	// Stretches of the timeline nothing is seen of - between the end of a
	// period and the start of the next (see court3d/parts.ts's EACH PERIOD
	// BEGINS AFRESH), or what of a dead ball the picture cuts past (see
	// court3d/coverage.ts) - ascending: gone straight past, no time in the
	// show.
	gaps?: readonly (readonly [number, number])[];
	// WHAT A REEL LEAVES OUT RUN THROUGH, quick (`fastAt` has it: see
	// court3d/between.ts), not cut past on black. `endsAt`: the end of the run
	// through what comes next - or of the one it is in - from t, played at `base`
	// times real time: where it is slow enough again for everybody to be seen as
	// he is (see court3d/lapse.ts), all of that wanted at once. None: no more of
	// them, or too short a one to get that quick.
	through?: { endsAt: (t: number, base: number) => number | undefined };
};
// (On from `t`: past a gap it is in. And how much of the way from `a` to `b`
// is gaps.)
const pastGaps = (show: Pick<Show, "gaps">, t: number): number => {
	const gap = show.gaps?.find(([a, b]) => t > a && t < b);
	return gap ? gap[1] : t;
};
// (A line whose moment falls in one goes up as the picture gets to it: the
// picture still on this side of it till they all have. Stepped by another
// device, a line over somewhere in one is over at its far end: not stood
// waiting for the word of the next on this side of it.)
const shortOfGap = (
	show: Pick<Show, "gaps">,
	t: number,
	follower: boolean,
): number => {
	const gap = show.gaps?.find(([a, b]) => t > a && t < b);
	return gap ? gap[follower ? 1 : 0] : t;
};
const gapsIn = (show: Pick<Show, "gaps">, a: number, b: number): number => {
	let ms = 0;
	for (const [from, to] of show.gaps ?? []) {
		ms += Math.max(0, Math.min(b, to) - Math.max(a, from));
	}
	return ms;
};

// (What the wipe needs of it.)
export type Replaying = Pick<Show, "replaySpeed" | "stingMost">;

// The timeline is in real time: played at 1x, a second of it is a second
// (bar the dead time it runs through fast). Watched quicker than this, a
// big play is not shown again.
export const REPLAY_RATE_MAX = 2;

// A replay showing: where it is (`at`), from and to (timeline ms) - and,
// asked for from the page (a highlight), it plays even with the game paused.
export type Replay = {
	at: number;
	from: number;
	to: number;
	asked?: boolean;
};

// THE WIPE: a replay is gone into, and come out of, behind a wipe across
// the picture in the colors of the team whose play it is, the way a
// broadcast does it - the cut made while it covers all of it. How far
// across it is, 0 to 1 (0.5: all of the picture covered): in over the last
// STING_IN ms (real time) before a replay cuts in, or before it is over, to
// the cut; then held over the picture while the other side of the cut is
// made ready to be drawn (`hold`), and on off it in as long.
export const STING_IN = 280;
// (All of the picture covered while it is this close to halfway across.)
export const STING_COVERS = 0.03;
export type Wipe = {
	// Whether a replay was showing last frame; when the picture last cut
	// behind the wipe, and when it was last held over all of the picture
	// (ms).
	was: boolean;
	cut: number | undefined;
	hold: number;
	// How far across it is (undefined: off the picture), and whether that
	// covers all of it.
	u: number | undefined;
	covered: boolean;
};
export const makeWipe = (): Wipe => ({
	was: false,
	cut: undefined,
	hold: -Infinity,
	u: undefined,
	covered: false,
});

export type PlayClock<R extends Replay = Replay> = {
	// Where the picture is on the timeline (ms).
	t: number;
	// How much of the show has been played (ms): the game played through at
	// its own pace, and the replays, but none of what is cut past. Two
	// devices playing the same game the same way agree on it, so it is how
	// one plays along with the other (see follow.ts).
	w: number;
	// How many game ms a show ms is through the step of the show it is in
	// (see runOn), and which step that is (-1: work it out again).
	pace: number;
	paceAt: number;
	// Following another device's sim the old way: where its picture is
	// estimated to be (see follow.ts).
	lead: number;
	// The last frame's clock (ms).
	last: number | undefined;
	// The replay showing now, and the next play that would get one (its
	// index in the show's replays) - and, one coming, the moment of the game
	// it cuts in at (for the wipe into it: see stingIn).
	replay: R | undefined;
	nextReplay: number;
	replayDue?: number;
	snapCam: boolean;
	// The cursor the page is catching up to (-1 none: it is with the picture)
	// - see goesBy. And, till it is there, where it was when it last moved and
	// when that was (ms): see ASK_AGAIN_MS.
	jumpTo: number;
	askedOn?: number;
	askedAt?: number;
	// Key plays: when the picture last came up out of black onto the next one
	// (ms) - and when it was held black for the picture to be ready.
	keyDip: number;
	keyHold: number;
	// The cursor it last asked the page to move on from (-1 none).
	readyFor: number;
	// Run through quick, what it has yet to ask the page for (see
	// LINES_TOGETHER_MS) - and when it last asked (ms).
	owed?: { to: number; from: number };
	toldAt?: number;
	// "Next play" while paused: show that one play, then hold.
	stepping: boolean;
	prevCursor: number;
	prevPaused: boolean;
	prevSkips: number;
	// Playing along: when (ms) it last had to cut to where the other picture
	// was - and, cut time after time, that it is not the same game over
	// there (see LOST_SLIPS).
	slips?: number[];
	lost?: boolean;
	// THE PICTURE'S OWN TIME (ms), for all in it that moves whether anything of the
	// game does or not - the crowd's arms, the benches: see livesOn.
	life: number;
};

// A PICTURE HELD IS HELD, ALL OF IT. Paused, the men stood still in the middle of a
// play and the building round them went on clapping: only the game went by the show's
// clock, everybody else by the wall's. So they go by one of the picture's own, which
// stops when it does - paused (`still`), or a clip played through, stood on
// its last frame - and goes on from there with it. (`ms`: how long this frame
// was. Stood with nothing paused - a dead ball, the page yet to say what is next, the
// last look round the building once a game is over - it goes on.)
export const livesOn = (
	s: Pick<PlayClock, "life" | "t" | "replay">,
	p: Pick<PlayInput, "stopAt">,
	ms: number,
	still: boolean,
): number => {
	const over = !s.replay && p.stopAt !== undefined && s.t >= p.stopAt;
	if (!still && !over) {
		s.life += ms;
	}
	return s.life;
};

export const makePlayClock = <R extends Replay>(
	paused: boolean,
	skips: number,
): PlayClock<R> => ({
	t: 0,
	w: 0,
	pace: 1,
	paceAt: -1,
	lead: 0,
	last: undefined,
	replay: undefined,
	nextReplay: 0,
	snapCam: true,
	jumpTo: -1,
	keyDip: -Infinity,
	keyHold: -Infinity,
	readyFor: -1,
	stepping: false,
	prevCursor: -1,
	prevPaused: paused,
	prevSkips: skips,
	life: 0,
});

// Before the cut: how far in it has come. Played at `base` times real
// time, the game going `rate` times as fast.
export const stingIn = (
	s: PlayClock,
	show: Replaying,
	base: number,
	rate: number,
): number | undefined => {
	const r = s.replay;
	if (r) {
		const left = (r.to - r.at) / (base * show.replaySpeed);
		return left < STING_IN ? 0.5 * (1 - left / STING_IN) : undefined;
	}
	if (s.replayDue === undefined) {
		return undefined;
	}
	// (In game time.)
	const lead = Math.min(STING_IN * rate, show.stingMost ?? Infinity);
	const d = s.replayDue - s.t;
	return d < lead ? 0.5 * (1 - Math.max(0, d) / lead) : undefined;
};
// The wipe this frame (after the clock's step - see stepShow).
export const wipeAt = (
	w: Wipe,
	s: PlayClock,
	show: Replaying,
	now: number,
	base: number,
	rate: number,
): number | undefined => {
	if (!!s.replay !== w.was) {
		w.was = !!s.replay;
		w.cut = now;
	}
	let u: number | undefined;
	if (w.cut !== undefined) {
		const e = now - Math.max(w.cut, w.hold);
		if (e < STING_IN) {
			u = 0.5 + (0.5 * e) / STING_IN;
		} else {
			w.cut = undefined;
		}
	}
	u ??= stingIn(s, show, base, rate);
	w.u = u;
	w.covered = u !== undefined && Math.abs(u - 0.5) <= STING_COVERS;
	return u;
};

// The cut nearest to t (for the dip to black across it), by binary search.
export const nearestCut = (cuts: number[], t: number): number | undefined => {
	let lo = 0;
	let hi = cuts.length - 1;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (cuts[mid]! < t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	const a = cuts[lo];
	const b = cuts[lo - 1];
	if (a === undefined) {
		return b;
	}
	return b !== undefined && t - b < a - t ? b : a;
};

// Whether the picture went through a cut between `before` (not) and `t`.
const cutIn = (cuts: number[], before: number, t: number): boolean => {
	let lo = 0;
	let hi = cuts.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (cuts[mid]! <= before) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo < cuts.length && cuts[lo]! <= t;
};

// The first of the show's replays not yet over by t (its cue after it).
const replayAfter = (show: Show, t: number) =>
	show.replays.findIndex((x) => x.cue > t);

// The show and the game run on together the same way on any device: in
// steps of STEP_MS of the show, the game at the pace it was going at each
// step's start - so where a frame happens to end makes no difference to
// where in the game a point in the show is, and two devices playing it
// agree on that through every quickening and slowing (see fastAt).
const STEP_MS = 8;

// On through `ms` of the show, no further than `limit` (timeline ms): what is
// left of it there.
const runOn = (
	s: PlayClock,
	show: Show,
	base: number,
	ms: number,
	limit: number,
): number => {
	let left = ms;
	let gap = show.gaps?.find(([, to]) => to > s.t);
	const last = limit;
	for (let n = 0; n < 1000 && left > 1e-9 && s.t < last; n++) {
		if (gap && s.t >= gap[0]) {
			s.t = Math.min(last, gap[1]);
			gap = show.gaps!.find(([, to]) => to > s.t);
			continue;
		}
		const limit = gap ? Math.min(last, gap[0]) : last;
		const k = Math.floor(s.w / STEP_MS + 1e-9);
		if (k !== s.paceAt) {
			s.pace = base * show.fastAt(s.t);
			s.paceAt = k;
		}
		const there = (limit - s.t) / s.pace;
		const step = Math.min(left, Math.max(1e-9, (k + 1) * STEP_MS - s.w), there);
		// (Exactly there, not a rounding short of it.)
		s.t = step === there ? limit : Math.min(limit, s.t + step * s.pace);
		s.w += step;
		left -= step;
	}
	return left;
};

// WHERE THE PICTURE CUTS TO NEXT, AND IN HOW LONG: the moment of it worked out
// before it is there (see court3d/courtFrames.ts cutSoon). Whichever comes
// first of all it is cut from by - a play shown again, what is cut past, the
// end of a key play - and on from there to what is seen next, the way stepShow
// goes. (Each of them was looked for by itself, wherever the picture went
// first: in on a man over a dead ball, what comes after that was worked out -
// and the key play over before the look was, it cut to the next of those, none
// of it ready: all of it in that one frame, 0.7 s of Alex's iPhone, 12-24.)
export type NextCut = {
	t: number;
	// (Screen ms - none: held where it is till it is worked out.)
	ms?: number;
	// (On the further picture of the game, gone on into there.)
	onward?: true;
};
// (A picture of the game, as shown - of its key plays, `plan`.)
type Showing = { show: Show; plan: KeySegment[] | undefined };
// (Gone on from `t`: the first moment from there on that is seen - none: no
// more of it.)
const LANDS_MOST = 100;
export const seenFrom = (
	{ show, plan }: Showing,
	t: number,
): number | undefined => {
	for (let n = 0; n < LANDS_MOST; n++) {
		const { at, next } = plan ? segmentAt(plan, t) : {};
		if (plan && !at) {
			if (!next) {
				return undefined;
			}
			t = next.t0;
			continue;
		}
		const gap = show.gaps?.find(([a, b]) => t >= a && t < b);
		if (!gap) {
			return t;
		}
		t = at ? Math.min(at.t1, gap[1]) : gap[1];
	}
	return t;
};
// (Between two of the key plays at `t`: the next of them, and the first moment
// of it that is seen.)
const keyNext = (
	show: Show,
	plan: KeySegment[],
	t: number,
): { seg: KeySegment; t: number } | undefined => {
	const { at, next } = segmentAt(plan, t);
	if (at || !next) {
		return undefined;
	}
	const to = seenFrom({ show, plan }, next.t0) ?? next.t0;
	return { seg: segmentAt(plan, to).at ?? next, t: to };
};
// (How long the picture takes from `a` to `b`, screen ms - none: longer than
// `most`.)
const PACED_BY = 80;
const PACED_MS = 12;
const takes = (
	show: Show,
	base: number,
	a: number,
	b: number,
	most: number,
): number | undefined => {
	let ms = 0;
	for (let t = a; t < b;) {
		// (Run through quick, further on at a time.)
		const pace = Math.max(1e-3, base * show.fastAt(t));
		const step = Math.min(Math.max(PACED_BY, pace * PACED_MS), b - t);
		ms += step / pace;
		t += step;
		if (ms > most) {
			return undefined;
		}
	}
	return ms;
};
// THE REEL OVER AT `t`, the game gone on into its next part there: where what
// comes next in that is run through to, too fast till then for anybody to be made
// out - none: he is straight on into a play of it, or it is never that fast.
export const runsOnTo = (
	{ show, plan }: Showing,
	t: number,
	base: number,
): number | undefined =>
	plan && !segmentAt(plan, t).at ? show.through?.endsAt(t, base) : undefined;
// (Two cuts closer together than this, ms of the game: as good as one.)
const CUTS_AS_ONE = 40;
export const nextCut = (
	s: Pick<PlayClock, "t" | "replay" | "replayDue" | "nextReplay">,
	here: Showing,
	base: number,
	// (No further off than this, screen ms.)
	most: number,
	// (The next part of the game in: gone on into at `from`.)
	further?: Showing & { from: number },
): NextCut | undefined => {
	const { show } = here;
	const { through } = show;
	// (Run through what it leaves out, nothing is cut past by the reel.)
	const plan = through ? undefined : here.plan;
	const reel = here.plan;
	if (through && reel && !s.replay) {
		// (On into the next part of the game from the end of the last of them:
		// run on through what is next there, to where that ends - nobody worked
		// out on it till then, see lapse.ts - or, none of it run through so
		// fast, there and then.)
		const last = further && reel.at(-1)?.t1;
		const lands = through.endsAt(s.t, base);
		const over =
			last !== undefined && last > s.t && (lands ?? Infinity) >= last;
		const on = over
			? { t: runsOnTo(further!, last, base) ?? last, onward: true as const }
			: lands === undefined
				? undefined
				: { t: lands };
		let ms = on && takes(show, base, s.t, over ? last : on.t, most);
		if (over && ms !== undefined && on!.t > last) {
			const rest = takes(further!.show, base, last, on!.t, most - ms);
			ms = rest === undefined ? undefined : ms + rest;
		}
		// (Unless there is a cut before it, in the one shown and to further on in
		// it.)
		const { at } = segmentAt(reel, s.t);
		const gap = show.gaps?.find(([, b]) => b > s.t);
		if (
			!at ||
			((!gap || gap[1] >= at.t1) && (s.replayDue ?? Infinity) >= at.t1)
		) {
			return ms === undefined ? undefined : { ...on!, ms };
		}
	}
	const leaves = (t: number) =>
		Math.min(
			show.gaps?.find(([, b]) => b > t)?.[0] ?? Infinity,
			(plan && segmentAt(plan, t).at?.t1) ?? Infinity,
			further?.from ?? Infinity,
		);
	const landing = (t: number): Omit<NextCut, "ms"> | undefined => {
		const on = seenFrom({ show, plan }, t);
		if (further && (on === undefined || on >= further.from)) {
			const there = seenFrom(further, t);
			return there === undefined ? undefined : { t: there, onward: true };
		}
		return on === undefined ? undefined : { t: on };
	};
	if (s.replay) {
		const { at, to } = s.replay;
		const ms = Math.max(0, to - at) / (base * show.replaySpeed);
		if (ms > most) {
			return undefined;
		}
		// (Back to where it was left, and on from there: right at a cut of its
		// own as often as not - see court3d/playback.ts afterTheLook.)
		const next = leaves(s.t);
		const on = landing(next - s.t < CUTS_AS_ONE ? next : s.t);
		return on && { ...on, ms };
	}
	if (plan && !segmentAt(plan, s.t).at) {
		return landing(s.t);
	}
	const again =
		s.replayDue === undefined ? undefined : show.replays[s.nextReplay];
	const at = Math.min(leaves(s.t), again?.cue ?? Infinity);
	if (at === Infinity) {
		return undefined;
	}
	const ms = takes(show, base, s.t, at, most);
	if (ms === undefined) {
		return undefined;
	}
	const on = again && again.cue <= at ? { t: again.replay().at } : landing(at);
	return on && { ...on, ms };
};

// Playing along, this many cuts to where the other picture was within this
// long (ms) - when, with it, there is one on joining late or after a skip
// there: the two are not showing the same game (an older build over there,
// say), and playing along only plays the same few seconds over and over -
// it is stepped line by line instead.
const LOST_SLIPS = 3;
const LOST_WITHIN = 20_000;
// (Or, a reel of the key plays, the other picture somewhere this one's reel
// leaves out - more than this far (ms) from any stretch of it: its reel is
// another, so the game it staged is.)
const OFF_REEL_MS = 1000;
const offReel = (plan: KeySegment[], t: number) =>
	!plan.some((x) => t > x.t0 - OFF_REEL_MS && t < x.t1 + OFF_REEL_MS);
// (The other picture where this one has staged the game: a part still to
// come here - or one before the part this one was staged from - says
// nothing of whether the two show the same game. This one has it still to
// stage: the other is not checked there, and a cut to it is no slip. Taken
// for one, a phone following a league-mate's game was stepped line by line
// for the rest of it the moment its first part was in, the other court a
// period on: on black behind it till it had staged every part from the
// tip - Alex's iPhone, 12-11.)
const inStaged = (p: PlayInput, t: number) =>
	!p.staged || (t >= p.staged.from && t <= p.staged.to);

// What the page says, this frame.
export type PlayInput = {
	cursor: number;
	paused: boolean;
	// How many times real time it plays at (1 is real time).
	rate: number;
	// Stepped by the device in charge of simming: never asks for a line.
	follower: boolean;
	// Playing along with it instead (see follow.ts).
	along: boolean;
	keyPlan: KeySegment[] | undefined;
	// What it leaves out run through, and how (see court3d/between.ts) - not cut
	// past.
	through?: Through;
	// The key plays of a game staged only so far (see parts.ts): the reel
	// goes on in a part still to come - held black at the end of what there
	// is of it till that is in, not run on into the plays it leaves out.
	keyMore?: boolean;
	// (That part in, gone on into from the next frame: run on through, nothing
	// to be held black for.)
	keyIn?: boolean;
	eventsLength: number;
	// The page on through its lines to `to`, the picture there - asked where
	// the page was at `from` or further: before that, it has gone back since,
	// and it is not to. (A jump: past more than the picture showed.)
	onReady: (to?: number, from?: number) => void;
	onJump?: (cursor: number, from?: number) => void;
	report?: { current: Shown | undefined };
	// What this picture staged (see stagedAs), said along with where it is.
	fp?: string;
	// The stretch of the game it has staged (ms - see parts.ts stagedSpan):
	// none said, all of it.
	staged?: { from: number; to: number };
	// A clip (a highlight played on its own): no further than this
	// (timeline ms) - and, all its lines up (the page's cursor at `until`),
	// on to there, whatever comes after it in the game.
	stopAt?: number;
	until?: number;
	// Whether the key play at `t` (its start, timeline ms) is worked out
	// ahead to be cut to (see Court3D's cutSoon) - or never will be: the
	// reel held on black at the end of the one before till it says so.
	// None said: always.
	cutReady?: (t: number) => boolean;
};

// (A clip with all its lines up: only its own end left to run to. Held at the
// next line's moment as in a game, one that never comes up in it, it was over
// there - in the middle of the wipe into its last play shown again.)
const clipOut = (p: PlayInput, cursor: number): boolean =>
	p.stopAt !== undefined && p.until !== undefined && cursor >= p.until;

// THE PICTURE NEVER WAITS FOR THE PAGE. Each line goes up on the page as the
// picture gets to its moment: the picture asks for it then, and the page's
// cursor moves on past it - and the picture stood at that moment till it heard
// so. On the page's own thread that is the next frame; from a court on a
// thread of its own it is there and back, a frame or a few of everybody
// standing still in the middle of a play - and with its frames worked out ahead
// of the screen (see court3d/far/aheadOfScreen.ts), the page asked only as
// each is seen, it was all of that and more: a quarter to half a second, at
// every line and after every cut to the next key play. Each of those pictures
// up right on time: nothing that counted them saw it (Alex's iPhone, 12-26).
//
// So the picture goes on by where the page will be once it has heard all it
// was asked: this cursor, the page's own or further (`jumpTo`). What the page
// says meanwhile is short of there, and no jump of its own (see onCursor).
export const goesBy = (
	s: Pick<PlayClock, "jumpTo">,
	p: Pick<PlayInput, "cursor" | "follower">,
): number => (p.follower ? p.cursor : Math.max(p.cursor, s.jumpTo));
// (Asked, and the page no further on for this long: asked again. It takes
// nothing from a page that doesn't step itself just then, say.)
const ASK_AGAIN_MS = 2000;
// (Lines gone by in one frame: no more than this.)
const LINES_MOST = 200;
// (What a reel leaves out run through: a line of the page's every frame or two,
// the whole page drawn again for each. Asked for together, this often.)
const LINES_TOGETHER_MS = 300;

// How far on the picture may run with the page's cursor where it is: to the
// moment of the next line, its line going up as it gets there. Stepped by
// another device, through to the end of that play: the word of it comes
// late and unevenly, and a picture that stages a play quicker than the
// other one (another build there) would otherwise stand on it, seconds at a
// time, waiting for it.
const stepTarget = (tl: Beats, cursor: number, follower: boolean) => {
	if (!follower) {
		return targetForCursor(tl, cursor);
	}
	const beat = tl.beats.find((b) => b.i >= cursor);
	return beat ? beat.end : tl.end;
};

// Follow the page's cursor: run on to the next line normally; cut straight
// there on a rewind or a big jump ahead (fast-forward, joining late: further on
// than this, ms).
const JUMP_MS = 9000;
export const onCursor = (
	s: PlayClock,
	tl: Beats,
	show: Show,
	{
		cursor,
		paused,
		skips,
		follower,
	}: { cursor: number; paused: boolean; skips: number; follower: boolean },
) => {
	const target = stepTarget(tl, cursor, follower);
	// "Next play": past what is left of the play now shown, straight on to
	// the next one - never back.
	const skipped =
		s.prevCursor >= 0 && skips !== s.prevSkips && cursor > s.prevCursor;
	// (Caught up to what it was asked - a line, a key play the picture went on
	// to, or the other picture: it is there already. The page gets there a line
	// at a time, so it can land through the end of the line the jump fell in -
	// one line on, not a jump of its own. Cut to that line's end, it was past
	// where the other picture was, and cut back a second later.)
	const expected =
		s.jumpTo >= 0 &&
		cursor >= s.prevCursor &&
		(cursor <= s.jumpTo || linesBetween(tl, s.jumpTo, cursor) <= 1);
	const snap =
		skipped ||
		(!expected &&
			(s.prevCursor < 0 ||
				cursor < s.prevCursor ||
				target < s.t - 1 ||
				(linesBetween(tl, s.prevCursor, cursor) > 2 &&
					(show.through
						? takes(show, 1, s.t, target, JUMP_MS) === undefined
						: target - s.t - gapsIn(show, s.t, target) > JUMP_MS))));
	if (snap) {
		const at = snapForCursor(tl, cursor);
		s.t = skipped ? Math.max(s.t, at) : at;
		s.snapCam = true;
		s.paceAt = -1;
		if (!skipped) {
			// (Whatever it was asked before: not from here.)
			s.jumpTo = -1;
			s.readyFor = -1;
			s.owed = undefined;
		}
	}
	if (follower) {
		// Where the other picture is: just past the play it last reported
		// (it reports one the moment it gets there) - or, after a cut, where
		// this one now is.
		s.lead = snap
			? s.t
			: Math.max(s.lead, s.t, targetForCursor(tl, s.prevCursor));
	}
	if (
		paused &&
		s.prevCursor >= 0 &&
		cursor > Math.max(s.prevCursor, s.jumpTo) &&
		!skipped
	) {
		// "Next play" while paused: show that one play, then hold.
		s.stepping = true;
	}
	if (s.prevPaused && !paused) {
		s.readyFor = -1;
	}
	if (s.snapCam) {
		s.replay = undefined;
		s.nextReplay = replayAfter(show, s.t);
	}
	s.prevCursor = cursor;
	s.prevPaused = paused;
	s.prevSkips = skips;
};

// Playing along: a cut to where the other picture was (see follow.ts) - up
// out of black when it is a long way, as onto the next key play.
const alignTo = <R extends Replay>(
	s: PlayClock<R>,
	p: PlayInput,
	f: Follow,
	show: Show<R>,
	r: FollowReport,
	now: number,
	dip: boolean,
) => {
	cutTo(f, r);
	s.t = r.t;
	s.w = r.w;
	s.paceAt = -1;
	const again =
		r.rp >= 0 ? show.replays.find((x) => Math.abs(x.cue - r.t) < 1) : undefined;
	s.replay = again ? { ...again.replay(), at: r.rp } : undefined;
	s.nextReplay = replayAfter(show, s.t);
	s.snapCam = true;
	if (dip) {
		s.keyDip = now;
		s.keyHold = -Infinity;
	}
	const slips = (s.slips ?? []).filter((x) => now - x < LOST_WITHIN);
	if (inStaged(p, r.t)) {
		slips.push(now);
	}
	s.slips = slips;
	if (slips.length >= LOST_SLIPS) {
		s.lost = true;
	}
	const by = goesBy(s, p);
	if (r.cursor > by && p.onJump) {
		s.jumpTo = r.cursor;
		p.onJump(r.cursor, by);
	}
};

// One frame: the clock run on to `now` (ms; `wall` is Date.now()). How long
// the frame was, how fast the timeline ran through it, whether the picture
// cut - and where it ran on to (`ran`), before any jump on past what a reel
// leaves out, or to where another device's picture is. `staging`: the game
// not ready yet, the picture on something to show meanwhile (the court's
// warm-ups) - up to `staging` ms of it.
export const stepShow = <R extends Replay>(
	s: PlayClock<R>,
	p: PlayInput,
	f: Follow,
	tl: Beats,
	show: Show<R>,
	staging: number | undefined,
	now: number,
	wall: number,
): { dt: number; rate: number; cut: boolean; ran: number } => {
	const dt = s.last === undefined ? 0 : Math.min(100, now - s.last);
	s.last = now;
	// Onto the game from what was shown while it was staged: first to where
	// the page is. The page's cursor reaches the clock after the picture has
	// had a frame or two of the game - and run on from the other clock,
	// seconds in, it was past the first line.
	if (staging === undefined && s.prevCursor < 0) {
		onCursor(s, tl, show, {
			cursor: p.cursor,
			paused: p.paused,
			skips: s.prevSkips,
			follower: p.follower,
		});
	}
	// Playing along with another device's picture: as much of the show as
	// holds a steady gap behind it - or a cut to where it was.
	let ms = dt;
	if (p.along && staging === undefined) {
		const step = followStep(f, s.w, wall, dt);
		ms = step.ms;
		if (step.snap) {
			alignTo(s, p, f, show, step.snap, now, true);
		}
		const said = f.reports.at(-1);
		if (
			p.keyPlan &&
			said &&
			said.rp < 0 &&
			!said.paused &&
			!show.through &&
			inStaged(p, said.t) &&
			offReel(p.keyPlan, said.t)
		) {
			s.lost = true;
		}
	}
	const reach = () => {
		const cursor = goesBy(s, p);
		return staging !== undefined
			? Math.min(staging, s.t + dt)
			: clipOut(p, cursor)
				? p.stopAt!
				: Math.min(
						shortOfGap(show, stepTarget(tl, cursor, p.follower), p.follower),
						p.stopAt ?? Infinity,
					);
	};
	let target = reach();
	// (There: the page asked for that line, and on by the one after it. Nothing
	// more to ask it for: false.)
	const tell = (to: number, from: number) => {
		if (show.through && show.fastAt(s.t) > 1) {
			s.owed = { to, from: s.owed?.from ?? from };
		} else {
			p.onReady(to, s.owed?.from ?? from);
			s.owed = undefined;
		}
	};
	const ask = (): boolean => {
		const cursor = goesBy(s, p);
		if (
			p.paused ||
			p.follower ||
			// (A clip, over: told so, the game's last line its own last or not.)
			!(cursor < p.eventsLength || clipOut(p, cursor)) ||
			s.readyFor === cursor
		) {
			return false;
		}
		s.readyFor = cursor;
		s.stepping = false;
		if (cursor < p.eventsLength && !clipOut(p, cursor)) {
			const beat = tl.beats.find((b) => b.i >= cursor);
			s.jumpTo = Math.min(p.eventsLength, beat ? beat.i + 1 : Infinity);
			tell(s.jumpTo, cursor);
		} else {
			if (s.owed) {
				p.onReady(s.owed.to, s.owed.from);
				s.owed = undefined;
			}
			p.onReady();
		}
		target = reach();
		return true;
	};
	if (s.jumpTo > p.cursor && !p.paused && !p.follower && !s.owed) {
		if (s.askedOn !== p.cursor) {
			s.askedOn = p.cursor;
			s.askedAt = now;
		} else if (now - s.askedAt! > ASK_AGAIN_MS) {
			s.askedAt = now;
			p.onReady(s.jumpTo, p.cursor);
		}
	} else {
		s.askedOn = undefined;
	}
	const base = p.rate;
	// Through the dead stretches, fast.
	let rate = base * show.fastAt(s.t);
	if (p.follower) {
		// Behind the device in charge of simming: hold a steady gap to where
		// its picture is, rather than running to the last play it reported
		// and stopping there. (Showing a play again, as it does too: its
		// clock held for it, as this one's is.)
		if (!p.paused && !s.replay) {
			s.lead = Math.min(
				target,
				pastGaps(
					show,
					advanceLead(
						Math.max(s.lead, s.t),
						target,
						dt,
						base * show.fastAt(s.lead),
					),
				),
			);
		}
		const k = followRate(
			show.through
				? (takes(show, 1, s.t, s.lead, JUMP_MS) ?? JUMP_MS)
				: s.lead - s.t - gapsIn(show, s.t, s.lead),
		);
		rate *= k;
		ms *= k;
	}
	const before = s.t;
	// The next play that would be shown again, and whether it would be -
	// unless stepping play by play, or watching on fast.
	const replays = show.replays;
	while (
		s.nextReplay >= 0 &&
		s.nextReplay < replays.length &&
		replays[s.nextReplay]!.cue <= before
	) {
		s.nextReplay += 1;
	}
	const next = replays[s.nextReplay];
	const again =
		!!next &&
		!p.paused &&
		!s.stepping &&
		p.rate <= REPLAY_RATE_MAX &&
		// (A reel of the key plays moves on to the next - but for a close
		// finish, shown the way it happened.)
		(!p.keyPlan || segmentAt(p.keyPlan, next.cue).at?.close === true);
	const plan = p.keyPlan;
	const keyOn = !!plan && !p.paused;
	// (Nothing of it planned yet - none of what is staged in it, see
	// planKeyPlays: held where it is.)
	const keyWait = () => !!plan && keyOn && !!p.keyMore && reelOver(plan, s.t);
	// (Or between two of them, the next not worked out yet to be cut to:
	// held on black there till it is - the frame cut to would otherwise
	// work it all out itself, a frame stuck. Where the next is only known
	// as it comes - the next part of the game in as the reel gets there -
	// there is no time to work it out ahead before.)
	const cutWait = () => {
		if (!keyOn || !p.cutReady || show.through) {
			return false;
		}
		const on = keyNext(show, plan, s.t);
		return !!on && !p.cutReady(on.t);
	};
	// A replay holds the live clock while it plays.
	const r = s.replay;
	if (staging !== undefined) {
		if (s.t < target) {
			s.t = Math.min(target, s.t + ms * rate);
		}
	} else if (r) {
		if (!p.paused || r.asked) {
			const at = r.at + ms * base * show.replaySpeed;
			s.w += (Math.min(at, r.to) - r.at) / (base * show.replaySpeed);
			r.at = at;
		}
		if (r.at >= r.to) {
			// Back to the game behind the wipe (see stingIn) - held over the
			// picture till everybody in it can be drawn at its size again.
			s.replay = undefined;
			s.snapCam = true;
			s.paceAt = -1;
		}
	} else if ((!p.paused || s.stepping) && s.t < target) {
		// On to the next line - stopping on the moment to show a play again,
		// or at the end of the key play shown, exactly there.
		// (Stepped by another device: on past the end of the play shown, if
		// that one isn't on to the next yet - it is still showing something
		// in between, its own reel being cut otherwise.)
		// (Run on past the end of it, through what comes after: only the last of
		// them is an end, the next still to come.)
		let seg = !keyOn
			? undefined
			: show.through
				? p.keyMore
					? plan.at(-1)
					: undefined
				: segmentAt(plan, s.t).at;
		if (seg && plan && p.follower) {
			const after = plan[plan.indexOf(seg) + 1];
			if (after ? p.cursor < after.cursor : !p.keyMore) {
				seg = undefined;
			}
		}
		const most = Math.min(
			again ? next.cue : Infinity,
			seg ? seg.t1 : keyWait() || cutWait() ? s.t : Infinity,
		);
		// (Past each line it comes to in it - see goesBy - no frame short for
		// one.)
		let left = ms;
		for (let n = 0; n < LINES_MOST; n++) {
			left = runOn(s, show, base, left, Math.min(target, most));
			if (s.t < target || s.t >= most || !ask()) {
				break;
			}
		}
	}
	// A play just over that is shown again: show it.
	if (!s.replay && next && next.cue > before && next.cue <= s.t) {
		s.nextReplay += 1;
		if (again) {
			s.t = next.cue;
			s.replay = next.replay();
			s.snapCam = true;
			s.paceAt = -1;
		}
	}
	s.replayDue = again && !s.replay && next.cue > s.t ? next.cue : undefined;
	// Through a cut: the camera starts fresh on the other side.
	const ran = s.t;
	let cut = cutIn(show.cuts, before, s.t);
	// Key plays only: past what is left out, straight on to the next
	// stretch shown - the page catching the score and the lines up to
	// it on the way.
	if (keyOn && !s.replay && !show.through) {
		const on = keyNext(show, plan, s.t);
		// (Stepped by another device, not before its page is there too;
		// nor before it is worked out to be cut to - see cutWait.)
		if (
			on &&
			(!p.follower || p.cursor >= on.seg.cursor) &&
			(p.cutReady?.(on.t) ?? true)
		) {
			if (p.along) {
				noteShown(f, { w: s.w, t: s.t, rp: -1 });
			}
			s.t = on.t;
			s.paceAt = -1;
			s.keyDip = now;
			cut = true;
			// (Stepped: the other picture went on to it first, and is on into
			// it by now.)
			if (p.follower) {
				s.lead = Math.max(s.lead, s.t + FOLLOW_BEHIND);
			}
			const by = goesBy(s, p);
			if (on.seg.cursor > by && p.onJump) {
				s.jumpTo = on.seg.cursor;
				p.onJump(on.seg.cursor, by);
			}
		}
	}
	// (The next stretch in a part of the game still to come: black till it
	// is in - see keyMore. Or not worked out yet: black till it is. None of
	// them shown yet, there is nothing to have dipped out of: the picture
	// stays up where the page came in.)
	const held = keyWait() && plan!.length > 0 && !(show.through && p.keyIn);
	if (!s.replay && (held || cutWait())) {
		s.keyHold = now;
	}
	// (There, and heard so by onCursor too: the page's controls and its cursor
	// are said one after the other, a frame between them now and then.)
	if (s.jumpTo >= 0 && Math.min(p.cursor, s.prevCursor) >= s.jumpTo) {
		s.jumpTo = -1;
	}
	// Playing along: still where the other picture was at each point it
	// said - or, if not (it skipped on), a cut to there.
	if (p.along && staging === undefined) {
		noteShown(f, { w: s.w, t: s.t, rp: s.replay?.at ?? -1 });
		const per = (t: number, rp: number) =>
			rp >= 0 ? base * show.replaySpeed : base * show.fastAt(t);
		for (const due of dueChecks(f, s.w)) {
			if (inStaged(p, due.t) && !agrees(f, due, per)) {
				alignTo(s, p, f, show, due, now, false);
				cut = true;
				break;
			}
		}
	}
	// (And the page on through its lines: see LINES_TOGETHER_MS.)
	const sayOwed = () => {
		if (
			s.owed &&
			(show.fastAt(s.t) <= 1 ||
				now - (s.toldAt ?? -Infinity) >= LINES_TOGETHER_MS)
		) {
			s.toldAt = now;
			p.onReady(s.owed.to, s.owed.from);
			s.owed = undefined;
		}
	};
	if (cut) {
		s.snapCam = true;
	}
	target = reach();
	if (s.t >= target && !s.replay && staging === undefined) {
		s.stepping = false;
		for (let n = 0; n < LINES_MOST && s.t >= target && ask(); n++) {}
	}
	sayOwed();
	if (p.report && staging === undefined) {
		p.report.current = {
			w: s.w,
			t: s.t,
			rp: s.replay?.at ?? -1,
			...(p.fp === undefined ? {} : { fp: p.fp }),
		};
	}
	return { dt, rate, cut, ran };
};
