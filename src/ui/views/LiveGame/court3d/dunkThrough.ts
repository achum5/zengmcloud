// A DUNK FROM THE TOP OF HIS JUMP ON: how long he has his hands on the rim, how
// he comes down off it and where to. Worked out as the director lays the dunk
// out, and over again once it is settled how he really comes in to it (see
// floor/inGame.ts intoHisFlight): what he does in the air is how he left the
// floor, whoever had him leave it.
//
// Only numbers and plain arithmetic: every device stages the same one.

import { dunkHeight } from "./dunkFlight.ts";
import { UP_G } from "./dunkUp.ts";
import { keyAt, letGo, shortOfRim } from "./evaluate.ts";
import { finishTravel } from "./finishTravel.ts";
import {
	clampPt,
	COURT_H,
	COURT_W,
	type Pt,
	type Pt3,
	RIM_Z,
	type Side,
	SIDELINE_GAP,
} from "./geometry.ts";
import { hash01 } from "./hash01.ts";
import {
	BOARD_BACK,
	BOARD_HALF,
	BOARD_LOW,
	playShot,
	SAMPLE_MS,
	type ShotPlay,
	TOUCH,
} from "./physics.ts";
import {
	type ActKeys,
	type AnimName,
	ANIMS,
	bodyOf,
	dunkKeysOf,
	holdBall,
	keyedPose,
	mirror as mirrorPose,
	skeleton,
	type Skeleton,
	standingReach,
	type V3,
} from "./poses.ts";

// How hard the floor pulls him up (feet a second, a second).
export const LAND_BRAKE = 18;
// Down off a dunk, how much his pace eases off as he runs on out of it
// (feet a second, a second) - pulled up harder only as the floor runs out
// ahead of him, as hard as LAND_BRAKE. Made dunks of 21 SportVU games (76):
// 7.0 ft/s 0.4 s after it left his hands, 4.8 a second after - not pulled
// up, the next thing taken on from there.
const EASE_OFF = 3.7;
// A dunk, for a typical player (taller ones jump less to get there, shorter
// ones more - see withBody): how high he gets (feet) - his hands up over the
// rim far enough to have the ball down through it, and no further.
export const DUNK_LEAP = RIM_Z + 1.25 - standingReach(bodyOf());
// (And one of this height, inches.)
export const dunkLeapOf = (inches: number): number =>
	DUNK_LEAP + standingReach(bodyOf()) - standingReach(bodyOf(inches));
// (How high the ball is over the rim as he throws it down: over the iron on
// its way, however he has his arms - both of them up with it reach less high
// than the one, his shoulder up under it - so he gets up that much more or
// less for it: see slamLeap. Over the iron by a couple of inches: NBA men get up
// about 30 inches for one, no more than they need to.)
const SLAM_OVER = 0.55;
// (What takes him longer up there: something done with it before it goes down.)
export const SHOW_DUNKS = new Set<AnimName>([
	"dunkPump",
	"dunkPump1",
	"windmill",
	"tomahawk",
]);
// WHERE HIS HAND IS AS HE SLAMS IT. Every dunk goes up in the one hand
// (see poses.ts gripOf), the ball out at the end of that arm - a foot and a
// half out to that side of him, not straight out in front - so he goes up
// where that puts the ball over the front of the rim (this far in from its
// front edge, feet), facing on the way he came at it: past the side of the
// rim, his arm up over it, not square to the middle of it with the ball
// out over the glass.
export const SLAM_IN = 0.45;
// (And this much of the way over to the side of it he comes by on.)
export const SLAM_SIDE = 0.2;
// PAST THE SIDE OF THE RING, NOT IN UNDER IT. A man's way through a dunk takes him by
// beside the net, his arm out over the rim to it: the middle one of 114 NBA dunks (21
// SportVU games) goes by .86 ft off to the side of it. (Straight on at it, his head went
// in through the net behind the ball, and the ball came down on it.) How far off this
// one does, at the least and so much more, and how much of that his arm has to reach over
// besides (see DunkHow.wide).
const GOES_BY: readonly [number, number] = [0.68, 0.4];
export const wideBy = (pid: number, t: number, hand: V3): number =>
	Math.max(
		0,
		GOES_BY[0] +
			GOES_BY[1] * hash01(pid * 59 + 11, Math.round(t / 7)) -
			SLAM_SIDE -
			Math.abs(hand.s),
	);
// (Out of his hand and down into the ring, ms.)
export const SLAM_IN_MS = 40;
const slamHands = new Map<ActKeys, V3>();
export const slamHand = (anim: AnimName, keys: ActKeys, left: boolean): V3 => {
	let v = slamHands.get(keys);
	if (!v) {
		v = holdBall(bodyOf(), keyedPose(keys, DUNK_SLAM), anim).ball;
		slamHands.set(keys, v);
	}
	return left ? { ...v, s: -v.s } : v;
};
export const slamLeap = (anim: AnimName, keys: ActKeys): number =>
	RIM_Z + SLAM_OVER - slamHand(anim, keys, false).u;
// A DUNK, AS FAR THROUGH IT AS ITS MOVE HAS HIM (see poses.ts): off the floor,
// the ball up at the top, thrown down, his hands on the rim and all his weight
// on them if he hangs on it (see HANG_GRIP), still hung, off it, and down on
// the floor again. When each of those comes is his own, dunk by dunk: how long
// he loads for it and how long he is on his way up to the rim, from the man and
// how he comes in to it (see dunkUp.ts); and from the slam on, as below.
export const DUNK_OFF = 0.16;
export const DUNK_TOP = 0.4;
export const DUNK_SLAM = 0.445;
const HANG_GRAB = 0.502;
const HANG_HELD = 0.651;
const HANG_OFF = 0.72;
const DUNK_LANDS = 0.9;
// (ms: his hands on it from the slam, held up on them, down from there, and up
// again out of his landing. Held on only as long as his swing on under it
// lets him - see dunkTravel: his hang hurried through, all that comes after
// it sooner.)
const GRAB_MS = 100;
const HELD_MS = 260;
const DROP_MS = 400;
const OUT_MS = 220;
const HANG_GRIP: readonly (readonly [number, number])[] = [
	[DUNK_SLAM, 0],
	[HANG_GRAB, 1],
	[HANG_HELD, 1],
	[HANG_OFF, 0],
];
// (How high he is through it: at the top of his jump as he throws it down; down
// from there as he would come down anyway, his arms bent on the rim, until they
// are out straight and it has him.)
const HANG_TAKES = 0.56;
const HANG_Z: readonly (readonly [number, number])[] = [
	[0, 0],
	[DUNK_OFF, 0],
	[DUNK_SLAM, DUNK_LEAP],
	[HANG_GRAB, DUNK_LEAP - 0.2],
	[HANG_TAKES, DUNK_LEAP - 0.9],
	[HANG_HELD, DUNK_LEAP - 1],
	[DUNK_LANDS, 0],
	[1, 0],
];
// (Up `leap` for it as he throws it down, that much of it still on him as his
// hands get to the rim.)
const GRABS_STILL = 0.6;
const hangZ = (leap: number): [number, number][] =>
	HANG_Z.map(([p, z]) => [
		p,
		z +
			(p === DUNK_SLAM ? 1 : p === HANG_GRAB ? GRABS_STILL : 0) *
				(leap - DUNK_LEAP),
	]);
// One he does not hang on - missed, or blocked: down from the top of it as
// from any jump, his arms down out of it as he comes (as far through his move
// by so much of his way down).
const MISS_DOWN: readonly (readonly [number, number])[] = [
	[HANG_GRAB, 0.25],
	[HANG_OFF, 0.5],
	[0.78, 0.7],
	[DUNK_LANDS, 1],
];
const fallMs = (feet: number): number =>
	1000 * Math.sqrt((2 * Math.max(0, feet)) / UP_G);
// When each part of his move comes (ms from when he gathers it), a dunk he
// `hangs` on or not, loaded for `loads` and `up` till it is thrown down, `from`
// that high up (feet: his own jump, a tall man's a small one and soon over).
export type DunkClock = readonly (readonly [number, number])[];
export const dunkClock = (
	loads: number,
	up: number,
	hangs: boolean,
	from: number,
): DunkClock => {
	const slam = loads + up;
	const lands = slam + fallMs(from);
	return [
		[0, 0],
		[DUNK_OFF, loads],
		[DUNK_SLAM, slam],
		...(hangs
			? ([
					[HANG_GRAB, slam + GRAB_MS],
					[HANG_HELD, slam + GRAB_MS + HELD_MS],
					[DUNK_LANDS, slam + GRAB_MS + HELD_MS + DROP_MS],
					[1, slam + GRAB_MS + HELD_MS + DROP_MS + OUT_MS],
				] as const)
			: ([
					...MISS_DOWN.map(([p, w]) => [p, slam + w * (lands - slam)] as const),
					[1, lands + OUT_MS],
				] as const)),
	];
};
// (Through pairs of keys, straight between: from the `i` one of each to the
// other.)
export const alongClock = (
	keys: readonly (readonly [number, number])[],
	x: number,
	i: 0 | 1,
): number => {
	const j = i === 0 ? 1 : 0;
	for (let k = 1; k < keys.length; k++) {
		if (x <= keys[k]![i]) {
			const a = keys[k - 1]!;
			const b = keys[k]!;
			const d = b[i] - a[i];
			return d > 0 ? a[j] + ((b[j] - a[j]) * Math.max(0, x - a[i])) / d : b[j];
		}
	}
	return keys.at(-1)![j];
};
// The quickest his hang goes by, as a share of its own time: his move
// hurried through it, not skipped from one end of it to the other.
const HANG_LEAST = 1 / 3;
// Less of his weight on it than this, he doesn't hang on it at all: he throws
// it down and goes on through, his hands down out of it with him.
const HANG_WEIGHT = 0.35;
// How far his swing on under the rim can pull his hands back off it (feet)
// before they come off it: by then the arm on it is past where it can hold
// his body (see evaluate's shortOfRim), and its last pull on him gives
// back into his swing as he lets go - no snap.
const HANG_PULL = 0.25;
// Meaning to hang on it, he goes on under it at no less than this of his pace: too
// fast for that, he is through and off it. (61 NBA dunks come in to on the run: a
// quarter of a second on, the slowest in twenty still had that much of it.)
const HANG_GIVES = 0.45;
// HOW LONG HE HAS HOLD OF IT, from as the ball leaves his hand (ms): so many of
// a hundred no longer than that. NBA men off film, 22 dunks: seven in ten are
// off it again in under a fifth of a second, their hand only on the iron on the
// way by; one in ten hangs there a third of a second and more. (Ours hung on it
// that long every time his swing let him, two dunks in three: pulled up dead
// under the net, and the ball came down through it onto him.)
const HOLDS: readonly (readonly [number, number])[] = [
	[0, 70],
	[0.5, 140],
	[0.8, 200],
	[1, 420],
];
// (Hung there: his hands getting to it, and his grip coming off the last of it, half
// of that.)
const HOLDS_LESS = GRAB_MS + 55;
export const dunkHolds = (pid: number, t: number): number =>
	alongClock(HOLDS, hash01(pid * 71 + 13, Math.round(t / 11)), 0);
// A dunk he does not hang on: as much of his pace as he keeps through the hit
// on the rim, or the hand that blocks it - over the first GRAB_MS after - (the
// missed dunks of 21 SportVU games: 7.3 ft/s as it left his hand, 5.8 a third
// of a second on).
const MISS_KEEP = 0.8;
// (And thrown down, his hand only on the iron on his way by. 105 dunks of 21
// SportVU games, a fifth of a second after it left his hand: of 11.1 ft/s 10.7,
// of 6.8 6.5, of 3.8 3.1.)
const MADE_KEEP = 0.95;
// Kept out of the glass, round his head, and round a hand or an elbow up
// there with it (feet, so much of a typical man's build - see bodyOf).
const HEAD_R = 0.9625 * bodyOf().headR;
const LIMB_R = 0.0385 * bodyOf().H;
// (His build looked at every DUNK_STEP of his move, where he goes every
// DUNK_LOOK_MS of it, and how fast he can go on found to within a
// 2^-DUNK_SEARCH share of it.)
const DUNK_STEP = 0.005;
const DUNK_LOOK_MS = 20;
const DUNK_SEARCH = 7;
// (Done with it this long after he is back on the floor, ms.)
const DOWN_MS = 60;
// (Dunked on a man right there in his way: what the hit on him leaves him with.
// The man he goes into is the one who gives - see poster.ts. 11 NBA dunks with
// one of theirs within a step ahead of him, a fifth of a second after: 70% of
// his pace, and 90% again by two. None of 120 was stopped dead. Ours were, every
// one: no room past the man, not even gone by then.)
const POSTER_KEEP = 0.75;
// How far a man can go from P along the way w (a unit) and still be in play
// (see inPlay): the floor ahead of a dunker, under the rim and on toward
// the baseline.
const floorAhead = (P: Pt, w: Pt): number => {
	let d = Number.POSITIVE_INFINITY;
	if (w.x > 1e-6) {
		d = Math.min(d, (COURT_W - 1 - P.x) / w.x);
	} else if (w.x < -1e-6) {
		d = Math.min(d, (1 - P.x) / w.x);
	}
	if (w.y > 1e-6) {
		d = Math.min(d, (COURT_H - SIDELINE_GAP - P.y) / w.y);
	} else if (w.y < -1e-6) {
		d = Math.min(d, (SIDELINE_GAP - P.y) / w.y);
	}
	return Math.max(0, Number.isFinite(d) ? d : 0);
};
// A DUNKER'S WAY ON THROUGH IT, from the top of his jump (`top`, there
// over `under`) on along `way`, flying in at `v` and facing `yaw` all
// through it (see evaluate's FINISH_FACING): nothing in the air to
// slow him, on under the rim after the slam and down still going, the
// floor pulling him up once he is on it - as far as the floor ahead lets
// him, and never into the glass: while any of him is up as high as it (his head, a hand not
// on the rim), he keeps that much of him out in front of it (see
// glassRoom).
//
// Missed or blocked (no `hang`): the hit on the rim, or the hand that
// blocks it, takes from his pace from `top` till DUNK_HIT - what he
// cannot keep through it (MISS_KEEP), more if there is not the room
// ahead for that.
//
// Made (`hang`): his hands go on it as he throws it down, the grab takes
// from his pace what he cannot keep, and the rim takes him in under it as
// they get there (`caught` - see evaluate's shortOfRim) - and he goes on
// from there, not put back out where he flew in once he lets go. He
// holds on, as far through the hang his move has, only as long as his
// swing on under it leaves his arms able to hold him (HANG_PULL):
// coming in slowly, all of it; flying in, he is through and off it again
// in a moment, as men going up for one in NBA tracking are, and only the
// hand he threw it down with gets to it (`one`) - or, too fast for even
// that, it slips off the iron as he swings on, and only brushes it on his
// way through (`grip`, how much his hands are on it). That hang is his
// clock through the move (see Act.clock), and how much of his weight the
// rim takes through it how high he is (`zKeys`, see heightsWith).
//
// `path`: where he is and how fast he is going, from `top` till he is
// pulled up on the floor - each leg of it run straight. (`anim`: his
// move as he does it - see ownWay.)
const through = (
	anim: AnimName,
	left: boolean,
	hang: boolean,
	under: Pt,
	way: Pt,
	yaw: number,
	rim: Pt,
	rimAt: Pt3,
	v: number,
	// (Of his pace: through the slam, and through the man he dunks on.)
	keeps: number,
	past: number,
	holds: number,
	{
		gather,
		times,
		keys,
		top,
		has,
		lets,
	}: {
		gather: number;
		times: DunkClock;
		keys: ActKeys;
		top: number;
		has: number;
		lets: number;
	},
): {
	ms: number;
	clock: [number, number][];
	zKeys: [number, number][];
	one: boolean;
	grip: [number, number][];
	path: { t: number; at: Pt; v: number }[];
	// (How much of his weight the rim takes: see weightOf.)
	weight: number;
} => {
	const body = bodyOf();
	// (How far through his act he is by each part of his move, all of his
	// hang in it - see dunkClock.)
	const dur = times.at(-1)![1];
	const full = times.map(([p, ms]) => [ms / dur, p] as [number, number]);
	const shareOf = (p: number) => alongClock(full, p, 1);
	const c = Math.cos(yaw);
	const sn = Math.sin(yaw);
	// (Off his body - forward, to his left - flat on the floor.)
	const flat = (o: { f: number; s: number }): Pt => ({
		x: o.f * c + o.s * sn,
		y: o.f * sn - o.s * c,
	});
	const ownOne = "oneArmRim" in ANIMS[anim];
	const leap = slamLeap(anim, keys);
	const heightsHung = hangZ(leap);
	const room = (from: Pt) => floorAhead(from, way);
	// His build through the move, a step of it at a time from the top of
	// his jump: his chest (for his arms to the rim), and what of him might
	// be up as high as the glass - where, off where he is, how high on
	// him, and how far round it to keep clear: his head, and his arms as
	// they are drawn, where they are not on the rim (`arm`: his own, the
	// one he throws it down with, or the other) - on the ball the way his
	// move holds it till he throws it down (see poses' holdBall: a dunk
	// in both hands has them both on it, not where his move's own arms
	// are), as his move has them from then.
	const gx = rim.x + (rim.x > COURT_W / 2 ? 1 : -1) * BOARD_BACK;
	const bd = rim.x > COURT_W / 2 ? 1 : -1;
	const toward = way.x * bd;
	const p0 = DUNK_TOP;
	const n = Math.ceil((1 - p0) / DUNK_STEP);
	const chests: V3[] = [];
	type At = { x: number; y: number; u: number };
	type Bit = At & { r: number; arm?: 1 | 2; held?: At };
	const high: Bit[][] = [];
	const at = (o: V3): At => ({ ...flat(o), u: o.u });
	for (let i = 0; i <= n; i++) {
		const p = p0 + i * DUNK_STEP;
		const q = keyedPose(keys, p);
		const sk = skeleton(body, left ? mirrorPose(q) : q);
		const hk = holdBall(body, q, anim, true, left).sk;
		chests.push(sk.chest);
		const arms = (s: Skeleton) =>
			[
				[left ? s.armL : s.armR, 1],
				[left ? s.armR : s.armL, 2],
			] as const;
		high.push([
			{ ...at(sk.head), r: HEAD_R },
			...arms(sk).flatMap(([a, k], j) =>
				(["mid", "end"] as const).map((part) => ({
					...at(a[part]),
					r: LIMB_R,
					arm: k,
					held: at(arms(hk)[j]![0][part]),
				})),
			),
		]);
	}
	// (How much his arms are on the ball at t, as his move holds it: from
	// when it is in his hands (`has` - a lob caught in the air, say; never,
	// tipped in) till it leaves them (`lets`), and coming off it after -
	// see evaluate's letGo.)
	const holding = (t: number) => (t < has ? 0 : letGo(anim, t - lets));
	// (Whether his hands are on the rim at `p` through his move, as it
	// has them - see HANG_GRIP.)
	const gripped = (p: number) =>
		hang && keyAt(HANG_GRIP as [number, number][], p) > 0;
	const step = (p: number) =>
		Math.max(0, Math.min(n, Math.round((p - p0) / DUNK_STEP)));
	const chestAt = (p: number) => chests[step(p)]!;
	// How far on along `way` from `from` he can be at `p` through his
	// move, `z` off the floor, and keep all of him that is up as high as
	// the glass out of it: in front of it, or off past the end of it -
	// not through its face, and not swept in round its end into it
	// either (a hand flung out wide as he flies in beside it). His hands
	// on the rim are where it is, out in front of it - `held` as much as
	// they are on it (both, or only his own with `one`), the rest of the
	// way to where his move has them (see evaluate's onRim).
	// (His own hand's place on it and the other's; with `one`, his own's
	// in the middle and the other not on it.)
	const gripAt = (s: number): Pt3 => {
		const o = flat({ f: 0, s });
		return { x: rimAt.x + o.x, y: rimAt.y + o.y, z: rimAt.z };
	};
	const onBoth = [
		gripAt((left ? 1 : -1) * 0.42),
		gripAt((left ? -1 : 1) * 0.42),
	];
	const onOne = [gripAt(0), undefined];
	const glassRoom = (
		p: number,
		z: number,
		one: boolean,
		held: number,
		from: Pt,
		ball: number,
	): number => {
		// (Worked out in numbers, nothing made: asked thousands of times a
		// dunk, for every way it is tried.)
		let most = Number.POSITIVE_INFINITY;
		const onRim = one ? onOne : onBoth;
		for (const b of high[step(p)]!) {
			const R = b.arm === undefined ? undefined : onRim[b.arm - 1];
			// (On the ball as much as he has it still, the rest of the way
			// where his move has it or on the rim - see evaluate's gripped.)
			const h = b.held ? ball : 0;
			const w = R ? (1 - h) * held : 0;
			const k = w < 1 ? 1 / (1 - w) : 0;
			let bx = b.x;
			let by = b.y;
			let bu = b.u;
			if (b.held) {
				const own = (1 - h) * (R ? 1 - held : 1);
				bx = (own * bx + h * b.held.x) * k;
				by = (own * by + h * b.held.y) * k;
				bu = (own * bu + h * b.held.u) * k;
			}
			const hi = (1 - w) * (z + bu) + w * (R?.z ?? 0);
			if (hi + b.r <= BOARD_LOW) {
				continue;
			}
			// (How far past its face it is, and off the middle of it, as
			// he goes on `s` along `way`: in it while both are too far.)
			const deep = ((1 - w) * (from.x + bx) + w * (R?.x ?? 0) - gx) * bd + b.r;
			const off = (1 - w) * (from.y + by) + w * (R?.y ?? 0) - COURT_H / 2;
			const wide = BOARD_HALF + b.r;
			const dx = (1 - w) * toward;
			const dy = (1 - w) * way.y;
			let d0 = -Infinity;
			let d1 = Infinity;
			if (Math.abs(dx) <= 1e-9) {
				if (!(deep > 0)) {
					d0 = Infinity;
					d1 = -Infinity;
				}
			} else if (dx > 0) {
				d0 = -deep / dx;
			} else {
				d1 = -deep / dx;
			}
			let y0 = -Infinity;
			let y1 = Infinity;
			if (Math.abs(dy) > 1e-9) {
				const ya = (-wide - off) / dy;
				const yb = (wide - off) / dy;
				y0 = Math.min(ya, yb);
				y1 = Math.max(ya, yb);
			} else if (!(Math.abs(off) < wide)) {
				y0 = Infinity;
				y1 = -Infinity;
			}
			const lo = Math.max(0, d0, y0);
			if (lo >= Math.min(d1, y1)) {
				continue;
			}
			// (In it already, he is kept from going on further into it -
			// not from going on out of it.)
			if (lo > 0 || dx > 1e-9) {
				most = Math.min(most, lo);
			}
		}
		return most;
	};
	// (Through the act, every so often.)
	const looks = (t0: number, t1: number) => {
		const k = Math.max(2, Math.ceil((t1 - t0) / DUNK_LOOK_MS));
		return Array.from({ length: k + 1 }, (_, i) => t0 + ((t1 - t0) * i) / k);
	};
	// How far along `way` he is at t: `v` from `top`, evenly to `pace`
	// over `r` ms, on at that.
	const along = (r: number, pace: number) => (t: number) => {
		const s = (t - top) / 1000;
		if (s <= 0) {
			return 0;
		}
		const rr = r / 1000;
		return s <= rr
			? v * s + ((pace - v) * s * s) / (2 * rr || 1)
			: ((v + pace) * rr) / 2 + pace * (s - rr);
	};
	const speed = (r: number, pace: number) => (t: number) =>
		t >= top + r ? pace : v + ((pace - v) * (t - top)) / (r || 1);
	// The quickest he can go on at, slowed to it evenly over `r` ms from
	// `top`, on at it till `lands`, and pulled up on the floor after, in
	// `space` feet: (v + pace) / 2 over r, pace on, pace^2 / 2 LAND_BRAKE.
	const k = 1 / (2 * LAND_BRAKE);
	const paceIn = (r: number, lands: number, space: number) => {
		const A = r / 2000;
		const B = Math.max(0, lands - top - r) / 1000;
		const cc = v * A - space;
		return cc < 0
			? Math.min(
					v,
					(-(A + B) + Math.sqrt((A + B) * (A + B) - 4 * k * cc)) / (2 * k),
				)
			: 0;
	};
	// (No faster than keeps him out of the glass: `fits`, whether a pace
	// does; or, not even stopped dead, stopped as soon as it has him.)
	const glassPace = (
		r: number,
		pace: number,
		fits: (r: number, a: number) => boolean,
		most: () => number,
	): [number, number] => {
		if (fits(r, pace)) {
			return [r, pace];
		}
		let lo = 0;
		let hi = pace;
		for (let i = 0; i < DUNK_SEARCH; i++) {
			const mid = (lo + hi) / 2;
			if (fits(r, mid)) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		if (!fits(r, 0) && v > 0) {
			return [Math.min(r, (2000 * most()) / v), 0];
		}
		return [r, lo];
	};
	// (His way through as legs: where he is at each of `marks` - and from
	// the last, eased off on the floor, or pulled up in what room there
	// is ahead of him.)
	const legs = (
		marks: number[],
		spot: (t: number) => Pt,
		pace: (t: number) => number,
		on: number,
		ahead: Pt,
	) => {
		const ts = [...marks]
			.filter((t) => t >= top && t <= on)
			.sort((a, b) => a - b)
			.filter((t, i, all) => i === 0 || t - all[i - 1]! >= 1);
		const path = ts.map((t) => ({ t, at: clampPt(spot(t)), v: pace(t) }));
		const last = path.at(-1)!;
		if (last.v > 0) {
			const space = room(spot(last.t));
			const brake = Math.min(
				LAND_BRAKE,
				Math.max(EASE_OFF, (last.v * last.v) / (2 * Math.max(1e-3, space))),
			);
			const d = (last.v * last.v) / (2 * brake);
			path.push({
				t: last.t + (last.v / brake) * 1000,
				at: clampPt({
					x: spot(last.t).x + ahead.x * d,
					y: spot(last.t).y + ahead.y * d,
				}),
				v: 0,
			});
		}
		return path;
	};

	if (!hang) {
		const zKeys: [number, number][] = [
			[0, 0],
			[shareOf(DUNK_OFF), 0],
			[shareOf(DUNK_SLAM), leap],
			[shareOf(DUNK_LANDS), 0],
			[1, 0],
		];
		const down = gather + dur * shareOf(DUNK_LANDS);
		const missRoom = (t: number) => {
			const u = (t - gather) / dur;
			return glassRoom(
				alongClock(full, u, 0),
				dunkHeight(zKeys, u),
				false,
				0,
				under,
				holding(t),
			);
		};
		let hit = Math.max(
			0,
			Math.min(down, gather + dur * shareOf(DUNK_SLAM) + GRAB_MS) - top,
		);
		const fall = (down - top - hit) / 1000;
		const space = room(under);
		// (Over the hit he slows evenly, so goes half of what he loses on
		// it less far than he would have.)
		const left0 = space - (v * hit) / 2000;
		let after =
			left0 > 0
				? finishTravel(
						v * Math.min(keeps, past),
						fall + hit / 2000,
						left0,
						LAND_BRAKE,
					).speed
				: 0;
		if (left0 <= 0) {
			hit = v > 0 ? (2000 * space) / v : 0;
		}
		[hit, after] = glassPace(
			hit,
			after,
			(h, a) =>
				looks(top, down).every((t) => along(h, a)(t) <= missRoom(t) + 1e-6),
			() => Math.min(...looks(top, down).map(missRoom)),
		);
		const d = along(hit, after);
		const spot = (t: number) => ({
			x: under.x + way.x * d(t),
			y: under.y + way.y * d(t),
		});
		const on = Math.max(down, top + hit);
		return {
			ms: dur,
			clock: full,
			zKeys,
			one: false,
			grip: [],
			path: legs([top, top + hit, on], spot, speed(hit, after), on, way),
			weight: 0,
		};
	}

	const held = shareOf(HANG_HELD) - shareOf(HANG_GRAB);
	// (His move with the share `cut` of his hang left out, and back on
	// the floor as far through his act as `lands`: all that comes after
	// his hang as much sooner.)
	const clockOf = (
		cut: number,
		lands = shareOf(DUNK_LANDS) - cut,
	): [number, number][] => [
		...full.filter(([, p]) => p <= HANG_GRAB),
		[shareOf(HANG_HELD) - cut, HANG_HELD],
		[lands, DUNK_LANDS],
		[1, 1],
	];
	const uOfWith = (cut: number, lands?: number) => {
		const ck = clockOf(cut, lands);
		return (p: number): number => alongClock(ck, p, 1);
	};
	// HOW HIGH HE IS THROUGH IT. Up off the floor he comes down as
	// anything thrown up does, from the top of his jump - unless the rim
	// takes his weight. Hung on it, all of his weight on his hands, he
	// is held up through his hang (HANG_Z: his fall stopped as they take
	// it, slipping only a little as he hangs, and dropped from there when
	// he lets go). Hurried through his hang, his hands take only as much
	// of it as he hangs on through - past the least his move is hurried
	// through (HANG_LEAST), the share of the rest of it left in - and he
	// drops for the rest: flying in as fast as he can get through it,
	// none of it, his hand only on it as he swings on through under it,
	// down and away as fast as from any jump. (A body as ours is, his
	// arms short for his height, held up on them his head is up level
	// with the bottom of the glass: only dropping lets him on under it -
	// as every NBA dunker coming in fast goes on, six or eight feet a
	// second past it, 21 SportVU games.) Heights through his act, and
	// when he is back on the floor.
	const weightOf = (cut: number) =>
		Math.max(0, Math.min(1, 1 - cut / (held * (1 - HANG_LEAST))));
	const heightsWith = (
		cut: number,
		hung: boolean,
	): { keys: [number, number][]; lands: number } => {
		const uOf = uOfWith(cut);
		const keys = heightsHung.map(([p, z]) => [uOf(p), z] as [number, number]);
		const w = hung ? 1 : weightOf(cut);
		if (w >= 1) {
			return { keys, lands: shareOf(DUNK_LANDS) - cut };
		}
		const s = dur / 1000;
		const u0 = shareOf(DUNK_SLAM);
		const at = (u: number) =>
			w * dunkHeight(keys, u) +
			(1 - w) * (leap - (UP_G / 2) * ((u - u0) * s) ** 2);
		const du = DUNK_LOOK_MS / dur;
		const out = keys.filter(([u]) => u <= u0);
		let u = u0;
		while (at(u + du) > 0) {
			u += du;
			out.push([u, at(u)]);
		}
		// (On the floor where it has him at 0, to within DUNK_SEARCH.)
		let lo = u;
		let hi = u + du;
		for (let i = 0; i < DUNK_SEARCH; i++) {
			const mid = (lo + hi) / 2;
			if (at(mid) > 0) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		out.push([hi, 0], [1, 0]);
		return { keys: out, lands: hi };
	};
	const phaseWith = (cut: number, lands?: number) => {
		const ck = clockOf(cut, lands);
		return (u: number): number => alongClock(ck, u, 0);
	};
	const slamT = Math.max(top, gather + dur * shareOf(DUNK_SLAM));
	const grabT = Math.max(slamT + 1, gather + dur * shareOf(HANG_GRAB));
	// (As much of his pace as his own hands on the rim leave him: see slowed.)
	let gives = 1;
	// His hang with the share `cut` of it left out, taken `off` his way in
	// (see caught) - kept out of the glass (`glass`), his hands on the rim
	// as his move has them or as `held` says, and as high as the rim
	// holds him (see heightsWith), or all of his weight on it (`hung`).
	type How = {
		glass?: boolean;
		hung?: boolean;
		held?: (t: number) => number;
	};
	const planWith = (
		cut: number,
		one: boolean,
		off: Pt,
		{ glass = true, hung = false, held }: How = {},
	) => {
		const heights = heightsWith(cut, hung);
		const uOf = uOfWith(cut, heights.lands);
		const phase = phaseWith(cut, heights.lands);
		const zAt = (t: number) => dunkHeight(heights.keys, (t - gather) / dur);
		const lands = Math.max(grabT, gather + dur * heights.lands);
		// (Taken in under it as his hands get to it - from the slam till
		// they are on it.)
		const inAt = (t: number) =>
			t <= slamT ? 0 : t >= grabT ? 1 : (t - slamT) / (grabT - slamT);
		const from = (t: number) => ({
			x: under.x + off.x * inAt(t),
			y: under.y + off.y * inAt(t),
		});
		// The pace he goes on at from the grab: as fast as he flew in,
		// or as fast as still leaves him room to come down and pull up in
		// the room there is.
		let ramp = grabT - top;
		const space = room(from(grabT));
		let pace = Math.min(v * past * gives, paceIn(ramp, lands, space));
		if (v * (ramp / 2000) >= space && v > 0) {
			ramp = (2000 * space) / v;
		}
		const glassAt = (t: number) => {
			const p = phase((t - gather) / dur);
			return glassRoom(
				p,
				zAt(t),
				one,
				held ? held(t) : gripped(p) ? 1 : 0,
				from(t),
				holding(t),
			);
		};
		if (glass) {
			[ramp, pace] = glassPace(
				ramp,
				pace,
				(r, a) =>
					looks(top, lands).every((t) => along(r, a)(t) <= glassAt(t) + 1e-6),
				() => Math.min(...looks(top, lands).map(glassAt)),
			);
		}
		const d = along(ramp, pace);
		const spot = (t: number) => {
			const o = from(t);
			return { x: o.x + way.x * d(t), y: o.y + way.y * d(t) };
		};
		return {
			uOf,
			phase,
			ramp,
			pace,
			lands,
			spot,
			zAt,
			keys: heights.keys,
			landU: heights.lands,
		};
	};
	// Where the rim takes him as his hands get to it (with both hands or
	// the one): as far as his arms are short of it then - in under it, up
	// to it from off to the side or still short of it - but never back
	// against the way he is going. That is the hang (see holdsHim).
	const grabZ = keyAt(heightsHung, HANG_GRAB);
	const caughtBy = (one: boolean): Pt => {
		const P = planWith(0, one, { x: 0, y: 0 }).spot(grabT);
		const D = flat(
			shortOfRim(
				body,
				{ chest: chestAt(HANG_GRAB) } as Skeleton,
				{ ...P, z: grabZ, yaw },
				rimAt,
				one,
				left,
			),
		);
		const a = Math.min(0, D.x * way.x + D.y * way.y);
		const C = { x: D.x - a * way.x, y: D.y - a * way.y };
		// (No further than the room there is.)
		const most = room(under);
		const L = Math.hypot(C.x, C.y);
		return L > most ? { x: (C.x * most) / L, y: (C.y * most) / L } : C;
	};
	let caught = [false, true].map(caughtBy);
	const planOf = (cut: number, one: boolean, how?: How) =>
		planWith(cut, one, caught[one ? 1 : 0]!, how);
	// How far his arms are short of the rim at t, through his hang (from
	// where it took him), the share `cut` of it left out: his swing on
	// under it (`across`), or all of it - and dropping away from it as
	// well, as far as the rim does not hold him up (see heightsWith).
	const shortAt = (
		plan: ReturnType<typeof planOf>,
		one: boolean,
		across = false,
	) => {
		return (t: number) => {
			const u = (t - gather) / dur;
			const short = shortOfRim(
				body,
				{ chest: chestAt(plan.phase(u)) } as Skeleton,
				{ ...plan.spot(t), z: plan.zAt(t), yaw },
				rimAt,
				one,
				left,
			);
			return across
				? Math.hypot(short.f, short.s)
				: Math.hypot(short.f, short.s, short.u);
		};
	};
	const gripOf = (plan: ReturnType<typeof planOf>) =>
		HANG_GRIP.map(([p, w]) => [plan.uOf(p), w] as [number, number]);
	// Whether his swing on under it pulls his hands no further off the
	// rim than HANG_PULL, all through his hang - his hang as fast as he
	// goes on through it of himself, all of his weight on it: how long he
	// hangs on is his own run's to say, not the glass's. (The glass only
	// keeps what of him would go into it out of it - see planWith. Asked
	// of a run it had already held back, it had him hang on as long as
	// it held him back for, his head and his hands held up at the glass
	// by it, and so held back again.)
	const holdsHim = (cut: number, one: boolean): boolean => {
		const plan = planOf(cut, one, { glass: false, hung: true });
		const g = gripOf(plan);
		const short = shortAt(plan, one, true);
		return looks(grabT, gather + dur * plan.uOf(HANG_OFF)).every(
			(t) => short(t) * keyAt(g, (t - gather) / dur) <= HANG_PULL,
		);
	};
	// (The longest of his hang he holds on through: less of it left out
	// holds him back the more.)
	const longest = (one: boolean): number => {
		if (holdsHim(0, one)) {
			return 0;
		}
		let lo = 0;
		let hi = held * (1 - HANG_LEAST);
		for (let i = 0; i < DUNK_SEARCH; i++) {
			const mid = (lo + hi) / 2;
			if (holdsHim(mid, one)) {
				hi = mid;
			} else {
				lo = mid;
			}
		}
		return hi;
	};
	// (As long as he means to, and no longer: see HOLDS. To hang there he has to hold
	// himself back by his hands, as much as it takes - see HANG_GIVES. In the one hand
	// if both would take more.)
	const means = Math.max(0, held - (holds - HOLDS_LESS) / dur);
	const going = (k: number): void => {
		gives = k;
		caught = [false, true].map(caughtBy);
	};
	const slowed = (by: boolean): number => {
		const at = (k: number): boolean => {
			going(k);
			return holdsHim(means, by);
		};
		if (at(1)) {
			return 1;
		}
		let lo = HANG_GIVES;
		if (!at(lo)) {
			return 0;
		}
		let hi = 1;
		for (let i = 0; i < DUNK_SEARCH; i++) {
			const mid = (lo + hi) / 2;
			if (at(mid)) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		return lo;
	};
	let one = ownOne;
	if (weightOf(means) >= HANG_WEIGHT) {
		const both = ownOne ? 0 : slowed(false);
		const his = both === 1 ? 0 : slowed(true);
		one ||= his > both;
		going(Math.max(both, his) || 1);
	}
	let cut = longest(one);
	if (cut > 0 && !one) {
		one = true;
		cut = longest(true);
	}
	cut = Math.max(cut, means);
	// His hands on it, as much as his swing leaves them: pulled further
	// off it than HANG_PULL, they give - the pull on him no more than that
	// (see evaluate's withBody) - and slip off it as he swings on, not to
	// take hold of it again; what hold is left let go of as the hang
	// lets go of it, over all of that. (All of the hang, if it holds him.)
	const gripFor = (plan: ReturnType<typeof planOf>) => {
		const g = gripOf(plan);
		const short = shortAt(plan, one);
		let kept = 1;
		return looks(slamT, gather + dur * plan.uOf(HANG_OFF)).map(
			(t): [number, number] => {
				const u = (t - gather) / dur;
				const k = keyAt(g, u);
				const pull = short(t) * k;
				const hold = pull > HANG_PULL ? HANG_PULL / pull : 1;
				if (t < grabT) {
					return [u, k * hold];
				}
				kept = Math.min(kept, hold);
				return [u, k * kept];
			},
		);
	};
	// (A hand his drop or his swing takes off it sooner than his move
	// lets go of it is where his move has it from then, as much as it is
	// off it, and kept out of the glass with the rest of him: his way on
	// through it planned again with his hands on the rim only as much as
	// they are.)
	const first = gripFor(planOf(cut, one));
	const plan = planOf(cut, one, {
		held: (t) => keyAt(first, (t - gather) / dur),
	});
	const grip = gripFor(plan);
	const on = Math.max(plan.lands, top + plan.ramp);
	// (Done with it DOWN_MS after he is back on the floor, however long he
	// hung there: on to what he does next.)
	const end = Math.min(dur, dur * plan.landU + DOWN_MS);
	const shorter = (ks: [number, number][]): [number, number][] =>
		ks.map(([u, x]) => [Math.min(1, (u * dur) / end), x]);
	return {
		ms: end,
		clock: shorter(clockOf(cut, plan.landU)),
		zKeys: shorter(plan.keys),
		one: one && !ownOne,
		grip: shorter(grip),
		path: legs(
			[top, slamT, grabT, top + plan.ramp, on],
			plan.spot,
			speed(plan.ramp, plan.pace),
			on,
			way,
		),
		weight: weightOf(cut),
	};
};

// What the director settles of it: how he goes up for it, and (ms, from as he
// gathers it) when he is at the top of it, has it in his hands - a lob, once he
// has caught it; `never`, not his to hold at all - and lets it go.
export type DunkHow = {
	loads: number;
	up: number;
	// (His own jump, feet.)
	from: number;
	hangs: boolean;
	holds: number;
	// (So much farther off to the side of the rim than his move has the ball out to
	// that side of him, feet: reached over to it - see wideBy.)
	wide: number;
	keeps: "made" | "met";
	poster: boolean;
	top: number;
	lets: number;
	has?: number;
	never?: true;
};
export type DunkThrough = ReturnType<typeof through>;
// Gathered at `gather`, done as `anim` has it (see ownWay), he is at the top of
// it over `under`, on along `way` at `v`.
export const dunkThrough = (
	how: DunkHow,
	{
		anim,
		left,
		oneFoot,
		lob,
	}: { anim: AnimName; left: boolean; oneFoot: boolean; lob: boolean },
	gather: number,
	under: Pt,
	way: Pt,
	v: number,
	rim: Pt,
	rimAt: Pt3,
): DunkThrough => {
	const go = (hangs: boolean) =>
		through(
			anim,
			left,
			hangs,
			under,
			way,
			Math.atan2(way.y, way.x),
			rim,
			rimAt,
			v,
			how.keeps === "made" ? MADE_KEEP : MISS_KEEP,
			how.poster ? POSTER_KEEP : 1,
			how.holds,
			{
				gather,
				times: dunkClock(how.loads, how.up, hangs, how.from),
				keys: dunkKeysOf(anim, oneFoot, hangs, lob),
				top: gather + how.top,
				has: how.never
					? Number.POSITIVE_INFINITY
					: how.has === undefined
						? Number.NEGATIVE_INFINITY
						: gather + how.has,
				lets: gather + how.lets,
			},
		);
	const held = go(how.hangs);
	// (Too little of his weight on the rim to call it hanging: he throws it
	// down and goes on through.)
	return how.hangs && held.weight < HANG_WEIGHT ? go(false) : held;
};
// Where he is at t on his way through it, from its top.
export const dunkWayAt = (path: DunkThrough["path"], t: number): Pt => {
	let i = 1;
	while (i < path.length - 1 && path[i]!.t < t) {
		i++;
	}
	const a = path[i - 1]!;
	const b = path[i];
	if (!b || t <= a.t) {
		return {
			x: a.at.x,
			y: a.at.y,
		};
	}
	// (Evenly from the one pace to the other, as far as from the one to the
	// other.)
	const T = b.t - a.t;
	const s = Math.min(1, (t - a.t) / T);
	const all = (a.v + b.v) / 2;
	const k = all > 1e-6 ? (a.v * s + ((b.v - a.v) * s * s) / 2) / all : s;
	return {
		x: a.at.x + (b.at.x - a.at.x) * k,
		y: a.at.y + (b.at.y - a.at.y) * k,
	};
};

// HOW HE THROWS IT DOWN. Hard, and on the way he is going himself: the ball
// leaves the net ahead of him and off to the side his body is not on. 85 NBA
// dunks (21 SportVU games), .1, .2, .3 and .5 s after it goes through: .6, .9,
// 1.3 and 1.6 ft on along his way, .5, .8, 1 and 1.4 off to a side, down at
// 8.2, 7.1, 6 and 3.4 ft (the middle half of them .2 s on between 6.4 and 7.7).
// (Dropped straight down out of the net, it came down on the man running on
// under it.) Hard as SLAM_DOWN, up to so much more; through the ring at no more
// than SLAM_ON over the floor; out of the net on so much of his pace.
const SLAM_DOWN: readonly [number, number] = [16, 34];
const SLAM_ON: readonly [number, number] = [3.5, 1.5];
const SWINGS_ON: readonly [number, number] = [0.15, 0.7];
const SWINGS_OFF: readonly [number, number] = [0.6, 2.6];
// (No side of it his, this near its line.)
const OVER_IT = 0.12;
export type Slam = { v: Pt3; swing: Pt; play: ShotPlay };
export const slamDown = (
	team: Side,
	pid: number,
	t: number,
	from: Pt3,
	rim: Pt,
	// (Where he is as he does, which way he is going and how fast.)
	his: Pt,
	way: Pt,
	pace: number,
): Slam => {
	const draw = (k: number) => hash01(pid * 53 + k, Math.round(t / 7));
	const across = { x: -way.y, y: way.x };
	const side = (his.x - rim.x) * across.x + (his.y - rim.y) * across.y;
	const off = (Math.abs(side) > OVER_IT ? side < 0 : draw(1) < 0.5) ? 1 : -1;
	const to = (on: number, over: number): Pt => ({
		x: way.x * on + across.x * off * over,
		y: way.y * on + across.y * off * over,
	});
	const hard = draw(2);
	const v = {
		...to(...SLAM_ON),
		z: -(SLAM_DOWN[0] + SLAM_DOWN[1] * hard * hard),
	};
	return {
		v,
		swing: to(
			pace * (SWINGS_ON[0] + SWINGS_ON[1] * draw(3)),
			SWINGS_OFF[0] + SWINGS_OFF[1] * draw(4),
		),
		play: playShot(team, from, v, undefined, 0),
	};
};
// The net gives: once it is down through the iron it goes as he threw it, `swing` (ft/s)
// on top of the way it comes down, the net with it. (Held straight down till it was out
// of the bottom of the net, it was .35 ft behind where 114 NBA dunks have it a tenth of
// a second on.)
export const outOfNet = (pts: readonly number[], swing: Pt): number[] => {
	let out = pts.length;
	while (out > 3 && pts[out - 4]! < RIM_Z - TOUCH) {
		out -= 3;
	}
	return pts.map((v, i) => {
		const s = Math.max(0, (Math.floor(i / 3) - out / 3) * SAMPLE_MS) / 1000;
		return i % 3 === 0 ? v + swing.x * s : i % 3 === 1 ? v + swing.y * s : v;
	});
};
