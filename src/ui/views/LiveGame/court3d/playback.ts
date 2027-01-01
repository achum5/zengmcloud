import { joyOver } from "./afterHorn.ts";
import {
	betweenAt,
	betweenSpeed,
	downTo,
	LAPSE_FROM,
	type Through,
} from "./between.ts";
import type { Chase, CourtTimeline, Fx } from "./director.ts";
import { cameraCuts } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import type { Follow } from "./follow.ts";
import { type KeySegment, segmentAt } from "./keyPlays.ts";
import { chaseShown, chaseSpan } from "./lens.ts";
import { tightAt } from "./coverage.ts";
import { inBreak } from "./reviews.ts";
import { WARMUP_MS } from "./pregame.ts";
import { attacks, other, type Side, withEndsAt } from "./geometry.ts";
import {
	onCursor as onShowCursor,
	stepShow,
	wipeAt as showWipeAt,
	type PlayClock as ShowClock,
	type PlayInput,
	type Replay as ShowReplay,
	nearestCut,
	type Show,
	STING_IN,
	type Wipe,
} from "./show.ts";

export { makeWipe, STING_COVERS, STING_IN } from "./show.ts";
export type { PlayInput, Wipe } from "./show.ts";

// THE 3D COURT'S CLOCK, frame by frame (the engine's: see show.ts): how far
// along the timeline the picture is, run on toward the page's cursor (see
// Court3D) - fast through the dead stretches, a big dunk shown again, the
// plays a reel of key plays leaves out run through (see between.ts) - and,
// watching along with another device's court, kept a steady moment behind it
// (see follow.ts).

// A dunk's replay: from just before he takes off to just after, in slow
// motion, once its own play is over. (A big basket's from his gather -
// longer before it goes in.)
const REPLAY_FROM = 1700;
const REPLAY_FROM_THREE = 2300;
const REPLAY_TO = 450;
// (On a man he went through, on past it as that man goes down.)
const REPLAY_TO_POSTER = 850;
// A block's: from as he goes up with it, on past it as the ball goes away.
const REPLAY_FROM_BLOCK = 1500;
const REPLAY_TO_BLOCK = 800;
export const REPLAY_AFTER = 1150;
export const REPLAY_SPEED = 0.42;
// Which plays are shown again: every dunk, the way a broadcast shows them
// all again - not only a big one (on somebody, off a lob, through contact)
// - and a big basket: a three in a tight finish, anything at the buzzer,
// an and-one; and a big block, at the rim, a dunk sent back (see Fx).
// (Never one its line kept from it: see Fx's noReplay.)
export const replayed = (f: Fx) =>
	!f.noReplay &&
	(f.kind === "dunk" ||
		(!!f.big && (f.kind === "swish" || f.kind === "block")));

// A replay showing (see show.ts) - and who it is of, the man who put the
// ball in, and the rim he put it in, for the camera to stay on (see
// replayAim); and, a dunk, when he threw it down (`slam`), for the camera
// to go round under the rim for it (see replayRig). (Asked for from the
// page - a highlight, see askedReplay - it plays even with the game paused.)
export type Replay = ShowReplay & {
	pid?: number;
	rim?: Side;
	slam?: number;
	// And the man who sent it back, a block's - kept in the picture too.
	also?: number;
	// Looked at again by the officials: on the ball, wherever it is.
	ball?: true;
	// A man gone over the line after a ball: of him (see scene.ts chaseAgain).
	chase?: Chase;
};

// Who had the ball last at or before t: the man who dunked it (it leaves his
// hands at the rim) or shot it.
export const lastHolder = (
	tl: CourtTimeline,
	t: number,
): number | undefined => {
	const ball = tl.ball;
	let lo = 0;
	let hi = ball.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (ball[mid]!.t0 <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	for (; k >= 0; k--) {
		const s = ball[k]!;
		if (s.kind === "hold") {
			return s.pid;
		}
		if (s.kind === "fly" && "pid" in s.from) {
			return s.from.pid;
		}
	}
	return undefined;
};

export const replayOf = (tl: CourtTimeline, f: Fx): Replay => {
	const block = f.kind === "block";
	const from =
		f.t -
		(f.kind === "swish"
			? REPLAY_FROM_THREE
			: block
				? REPLAY_FROM_BLOCK
				: REPLAY_FROM);
	const pid = lastHolder(tl, f.t);
	// (A block's rim: the one the shot went at - the end the blocker's
	// team defends, as the baskets were then.)
	const blocker = f.team;
	const rim =
		block && blocker !== undefined
			? withEndsAt(tl, f.t, () => attacks(other(blocker)))
			: f.rim;
	return {
		at: from,
		from,
		to:
			f.t +
			(block
				? REPLAY_TO_BLOCK
				: f.on === undefined
					? REPLAY_TO
					: REPLAY_TO_POSTER),
		...(pid === undefined ? {} : { pid }),
		...(rim === undefined ? {} : { rim }),
		...(f.kind === "dunk" ? { slam: f.t } : {}),
		...(block && f.pid !== undefined ? { also: f.pid } : {}),
	};
};

// A PLAY SHOWN AGAIN BECAUSE THE PAGE ASKED (a highlight tapped): the line
// that ended at `cursor` - from the beat before it (the shot, for the line
// that says how it went) to the end of its own - shown the way a dunk is
// shown again, off the moment the court marked in it (the basket, the
// block), and then back to the game where it was.
export const askedReplay = (
	tl: CourtTimeline,
	cursor: number,
): Replay | undefined => {
	const i = cursor - 1;
	let k = -1;
	for (let j = 0; j < tl.beats.length; j++) {
		if (tl.beats[j]!.i <= i) {
			k = j;
		} else {
			break;
		}
	}
	const beat = tl.beats[k];
	if (!beat) {
		return undefined;
	}
	const from = tl.beats[k - 1]?.preStart ?? beat.preStart;
	const marked = tl.fx.find(
		(f) =>
			(f.kind === "dunk" || f.kind === "swish" || f.kind === "block") &&
			f.t >= from &&
			f.t <= beat.end + 300,
	);
	if (marked) {
		return { ...replayOf(tl, marked), asked: true };
	}
	const pid = lastHolder(tl, beat.actionStart);
	const start = Math.max(from, beat.end - REPLAY_FROM);
	return {
		at: start,
		from: start,
		to: beat.end + REPLAY_TO,
		...(pid === undefined ? {} : { pid }),
		asked: true,
	};
};

// How the court is shown (see show.ts): fast through the dead stretches
// (see fastAt), the camera's cuts (see cameraCuts), and the plays shown
// again - their replays from REPLAY_AFTER past each, slowed right down, the
// wipe in never back over the play itself.
const REPLAYS = { replaySpeed: REPLAY_SPEED, stingMost: REPLAY_AFTER - 400 };
// A PLAY IN A GAME'S LAST MOMENTS - the shot that won it - is not shown again
// with what is left on the clock still to play, nor over the winners going up
// all over the man who made it: once they have been seen at it, up close (see
// afterHorn.ts), the way every broadcast goes back to one. The horn gone no
// more than this long after it (ms).
const AT_THE_HORN = 3500;
const hornOf = (tl: CourtTimeline): number | undefined => {
	const over = tl.beats.at(-1);
	return over?.type === "gameOver" ? over.actionStart : undefined;
};
// (What they are looking at at the monitor: once they are seen to be - see
// reviews.ts.)
const REVIEW_CUE = 1500;
const REVIEW_OF = {
	out: { from: 1900, to: 260 },
	flagrant: { from: 1500, to: 900 },
} as const;
const reviewReplays = (tl: CourtTimeline): Shown[] =>
	(tl.reviews ?? [])
		.filter((r) => !inBreak(r))
		.map((r) => {
			const span = REVIEW_OF[r.kind === "flagrant" ? "flagrant" : "out"];
			const from = r.call - span.from;
			return {
				t: r.call,
				cue: r.t0 + REVIEW_CUE,
				replay: () => ({
					at: from,
					from,
					to: r.call + span.to,
					ball: true as const,
				}),
			};
		});
// A MAN GONE INTO THE SEATS AFTER A BALL is shown again too, and so is one
// down along the near sideline: the game's own camera is up behind the
// people he went in among, and their backs are all it has of it.
// (Not with the game about to be over.)
const chaseReplays = (tl: CourtTimeline, horn = Infinity): Shown[] =>
	(tl.chases ?? [])
		.filter((c) => chaseShown(c) && horn - c.t1 > AT_THE_HORN)
		.map((c) => {
			const [from, to] = chaseSpan(c);
			return {
				t: c.there,
				cue: c.t1,
				replay: () => ({ at: from, from, to, pid: c.pid, chase: c }),
			};
		});
type Shown = { t: number; cue: number; replay: () => Replay };
const replaysOf = (tl: CourtTimeline): Shown[] => {
	const horn = hornOf(tl);
	const out: Shown[] = [];
	for (const f of tl.fx) {
		if (!replayed(f)) {
			continue;
		}
		let cue = f.t + Math.max(REPLAY_AFTER, f.seen ?? 0);
		if (horn !== undefined && horn >= f.t && horn - f.t <= AT_THE_HORN) {
			// (Two of them that late: one straight after the other.)
			cue = Math.max(horn + joyOver(tl), (out.at(-1)?.cue ?? 0) + 1);
		}
		out.push({ t: f.t, cue, replay: () => replayOf(tl, f) });
	}
	const looks = [...reviewReplays(tl), ...chaseReplays(tl, horn)];
	return looks.length > 0
		? [...out, ...looks].sort((a, b) => a.cue - b.cue)
		: out;
};
// WHAT OF A DEAD BALL IS CUT PAST (see coverage.ts), with what there is
// nothing in at all.
const gapsOf = (tl: CourtTimeline): [number, number][] =>
	[...(tl.gaps ?? []), ...(tl.skips ?? [])].sort((a, b) => a[0] - b[0]);
// (A play shown again over a dead ball: once the man the picture is in tight
// on has been seen, and from it straight on to the game's camera - never out
// of the middle of him and back, nor from what is not seen at all.)
const afterTheLook = (tl: CourtTimeline, list: Shown[]): Shown[] => {
	let last = -Infinity;
	return list.map((x) => {
		const on = tightAt(tl.tights, x.cue);
		const past = tl.skips?.find(([a, b]) => x.cue > a && x.cue < b);
		const cue = Math.max(
			on ? on.t1 - 1 : past ? past[0] - 1 : x.cue,
			// (Two of them there: one straight after the other.)
			last + 0.1,
		);
		last = cue;
		return cue === x.cue ? x : { ...x, cue };
	});
};
// (With a reel of it that runs `through` what it leaves out: see between.ts.)
type Reel = Pick<PlayInput, "keyPlan" | "through">;
const reelShows = new WeakMap<
	KeySegment[],
	{ tl: CourtTimeline; through: Through; show: Show<Replay> }
>();
const reelShow = (
	tl: CourtTimeline,
	plan: KeySegment[],
	through: Through,
): Show<Replay> => {
	const had = reelShows.get(plan);
	if (had && had.tl === tl && had.through === through) {
		return had.show;
	}
	const show: Show<Replay> = {
		...courtShow(tl),
		fastAt: (t) => {
			const out = betweenAt(plan, t);
			return out
				? betweenSpeed(through, t - out.from, out.to - t)
				: fastAt(tl, t);
		},
		through: {
			endsAt: (t, base) => {
				const { at, next } = segmentAt(plan, t);
				const to = at ? plan[plan.indexOf(at) + 1] : next;
				if (!to) {
					return undefined;
				}
				const end = to.t0 - downTo(through, LAPSE_FROM / base);
				const { from } = betweenAt(plan, to.t0 - 1e-3)!;
				return end > t &&
					base * betweenSpeed(through, end - from, to.t0 - end) >=
						LAPSE_FROM - 0.1
					? end
					: undefined;
			},
		},
	};
	reelShows.set(plan, { tl, through, show });
	return show;
};
const shows = new WeakMap<CourtTimeline, Show<Replay>>();
export const courtShow = (tl: CourtTimeline, reel?: Reel): Show<Replay> => {
	if (reel?.keyPlan && reel.through) {
		return reelShow(tl, reel.keyPlan, reel.through);
	}
	let show = shows.get(tl);
	if (!show) {
		const gaps = gapsOf(tl);
		show = {
			...REPLAYS,
			fastAt: (t) => fastAt(tl, t),
			cuts: cameraCuts(tl),
			...(gaps.length > 0 ? { gaps } : {}),
			replays: afterTheLook(tl, replaysOf(tl)),
		};
		shows.set(tl, show);
	}
	return show;
};

// (The replay that cuts in at `cue`: see PlayClock's replayDue.)
export const replayDueAt = (
	tl: CourtTimeline,
	cue: number,
): Replay | undefined =>
	courtShow(tl)
		.replays.find((r) => r.cue === cue)
		?.replay();

export type PlayClock = ShowClock<Replay>;

// A CLIP'S END (a highlight played on its own - see Court3D's `until`): a
// moment past the end of the last line before `cursor`, short of the next
// one's - and if it is a play shown again, past that. One that runs out the
// game goes on through the horn, for as long as the winners are seen at it.
const CLIP_TAIL = 1800;
// (And on past a play shown again: till the wipe back is off the picture -
// and, the game over, for a look at what it left behind.)
const REPLAY_TAIL = STING_IN + 120;
const HORN_TAIL = 1700;
export const clipStopAt = (tl: CourtTimeline, cursor: number): number => {
	const k = tl.beats.findLastIndex((b) => b.i < cursor);
	const beat = tl.beats[k];
	if (!beat) {
		return tl.end;
	}
	// (Never as far as the next line happening: held on that, the score bug had what
	// it says - the next period on, its clock full, or the horn - for as long as
	// the clip stood there done.)
	const next = (tl.beats[k + 1]?.actionStart ?? Infinity) - 1;
	const horn = hornOf(tl);
	const toHorn = horn !== undefined && horn - beat.actionStart <= AT_THE_HORN;
	let stop = toHorn ? horn + joyOver(tl) : Math.min(beat.end + CLIP_TAIL, next);
	// (Over before the picture is in tight on anybody over the dead ball after
	// it.)
	const on = tl.tights?.find((x) => x.t1 > beat.end && x.t0 < stop);
	if (on && !toHorn) {
		stop = Math.min(stop, Math.max(beat.end, on.t0));
	}
	// (Its last play - or, through the horn, the one before that.)
	for (const { t, cue } of afterTheLook(tl, replaysOf(tl))) {
		if (
			t >= Math.min(beat.preStart, (horn ?? Infinity) - AT_THE_HORN) &&
			t <= beat.end + 300
		) {
			stop = Math.max(stop, cue + (toHorn ? HORN_TAIL : REPLAY_TAIL));
		}
	}
	return Math.min(tl.end, stop);
};

// Follow the page's cursor: run on to the next line normally; cut straight
// there on a rewind or a big jump ahead (fast-forward, joining late).
export const onCursor = (
	s: PlayClock,
	timeline: CourtTimeline,
	input: {
		cursor: number;
		paused: boolean;
		skips: number;
		follower: boolean;
	} & Partial<Reel>,
) => {
	onShowCursor(s, timeline, courtShow(timeline, input as Reel), input);
};

// One frame: the clock run on to `now` (ms; `wall` is Date.now()) - the
// warm-ups' while `staging` (see pregame.ts). How long the frame was, how
// fast the timeline ran through it, and the director's cut nearest where it
// got to (for the dip to black across it: see Court3D). Into a look at a man,
// the huddle or the building, and back, is a straight cut, as on any
// broadcast.
export const stepPlay = (
	s: PlayClock,
	p: PlayInput,
	f: Follow,
	tl: CourtTimeline,
	staging: boolean,
	now: number,
	wall: number,
	// How far what is shown while staging runs (ms): the warm-ups' length,
	// or - a scene of its own (see authored.ts), which holds itself at its
	// end - as long as it takes.
	stagingFor = WARMUP_MS,
): { dt: number; rate: number; cut: number | undefined } => {
	const show = courtShow(tl, staging ? undefined : p);
	const { dt, rate, ran } = stepShow(
		s,
		p,
		f,
		tl,
		show,
		staging ? stagingFor : undefined,
		now,
		wall,
	);
	return { dt, rate, cut: nearestCut(tl.cuts, ran) };
};
// (The cut nearest `t`, for a picture stepped some other way.)
export const cutNear = (tl: CourtTimeline, t: number) => nearestCut(tl.cuts, t);

// The wipe this frame (after the clock's step - see stepPlay). Played at
// `base` times real time, the game going `rate` times as fast.
export const wipeAt = (
	w: Wipe,
	s: PlayClock,
	now: number,
	base: number,
	rate: number,
): number | undefined => showWipeAt(w, s, REPLAYS, now, base, rate);
