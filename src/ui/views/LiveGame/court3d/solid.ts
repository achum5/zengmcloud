// BODIES ARE SOLID. Two men are never in the same place: whatever staged
// where each of them goes - the director's runs, the stepper, the possession
// sim, the learned engine's frames, everything done to them after (kept in
// bounds, set on the lane, kept off a contest, carried) - once it is all
// done, nobody's middle is ever nearer another's than BODY_MIN. Each stage
// keeps its men apart its own way, at its own distance (the director's
// keep-apart and keep-off, the learned engine's own gap), each leaving out
// what it does not stage or what it lets through on purpose: a man going
// by at speed, a box-out pair coming out of it, a rebound gone up for
// through the man who was boxing him out, a run laid by one stage through
// a man laid by another. Then two bodies are drawn inside each other
// (the awkward-moment scan, 12-10: a dozen or more a game seen at real
// speed, the two middles under a foot apart).
//
// So this is the last thing done to where the men are, and holds for all of
// it: wherever two men (either side, any time either is on the floor) come
// nearer than that, the one who gives way steps aside off the other - as
// the director's own keep-apart steps a man aside (a Nudge: eased over at a
// step's pace before they meet and back after, his feet stepping it - see
// evaluate.ts asideAt) - by as much as keeps them that far apart, both of
// them halfway if neither is the one to stay put. What each is doing says
// who stays: the man with the ball, going up with a shot or for the ball,
// a hand at the ball, a man down on the floor or sat there - then a man set
// in a screen or the post - then a man in it with the other (a box-out, a
// contest) - then anybody. A few goes, for a step aside that takes a man
// into a third.
//
// Not two men meant to be up against each other: dapping up, hugging, one
// pulling the other up off the floor.
//
// THE BALL IS SOLID TOO. A pass in the air goes by a man, not through him
// (the scan, 12-12: after every pass's way was worked out, its man stepped
// off its line, and the bodies kept apart after that, still a pass a game
// through a body - a man stepped off it stepped back onto it to keep off
// another, a man the step was left to the next pass forgot). So the ball
// is one of the bodies here: from the passer's hands to the catcher's, as
// it really goes (up and down under gravity, off the floor), wherever it
// is lower than the top of a man's head and nearer his middle than
// BALL_ROOM, he steps off its way - the ball never gives way, and never the
// two at either end of it; nor a man in his own shot, down on the floor,
// at the ball himself (see STAYS). Kept off it with the rest at once, he is
// never stepped back onto it. (Where the ball leaves the passer's hands and
// comes into the catcher's is first worked out from how each holds it, the
// way he faces - and, by an end a man is near, read off the picture exactly:
// a pass thrown off a catch, the hands still on their way up, goes from
// lower than the throw's own pose has them. The exact look is dear, so it is
// only taken there.)
//
// BODY_MIN, middle to middle (feet): as the men are drawn, two whose
// middles are under a foot apart have chests or hips inside each other -
// 6% of pairs at 0.9-1.0 ft, 1% at 1.0-1.1, none past (the scan's tapes,
// 12-10) - and no nearer than chest to back is how near a box-out, the
// post or a screen has them.

import { legsOf, liesOut } from "./balance.ts";
import type { Act, BallSeg, CourtTimeline, Nudge, Track } from "./director.ts";
import { givesWay } from "./heavy.ts";
import {
	BLOCKS,
	COURT_W,
	officialWith,
	outOfBlock,
	type Pt,
	type Pt3,
	STANCHION_FRONT,
	TABLE_Y,
	BALL_R,
} from "./geometry.ts";
import {
	ballLetGoAt,
	nearEnough,
	EMBRACES,
	evalBall,
	floorSpotTo,
	jumpingAt,
	keyAt,
	forgetTurns,
	GRAVITY,
	whileStill,
	yawTarget,
} from "./evaluate.ts";
import { hipsAt } from "./moves/falls.ts";
import { OVER_CLEAR, OVER_ENDS } from "./learned/overTop.ts";
import { letSide } from "./passHands.ts";
import {
	type AnimName,
	type Body,
	bodyOf,
	CATCH_SHOWN,
	handsSpot,
	overheadHeights,
	lobbedShown,
} from "./poses.ts";

export const BODY_MIN = 1.1;
// (A little past it, so the step aside does not leave them right on it.)
const BODY_MARGIN = 0.05;
// GOING BY EACH OTHER they leave more: two men up against each other, or
// hand in hand down the floor, are as near as that - two running past one
// another bend their ways round, and the quicker they go against each other
// the further (21 tracked NBA games: nearer than 1.5 ft 6.6 times a minute at
// over 4 ft/s between them, 2.3 at over 8 - kept apart by BODY_MIN alone ours
// did 15 and 8, all of them right on it). So from this quick against each
// other to this (feet a second) the least two leave grows by this much, and
// anybody who would go by nearer than the widest of it goes by further off:
// those who would be nearest still nearest, as spread as they were.
const BY_FROM = 3;
const BY_FULL = 10;
const BY_LEAST = 0.5;
const BY_WIDE = 1.9;
// (Bent round over longer than a step aside: at no more than this, feet a
// second.)
const BY_FTPS = 4;
// Looked at every this many ms, from the first look to the last.
const BODY_STEP = 50;
// Stepped aside at no more than this (feet a second, on top of his run - as
// the director's steps aside, NUDGE_FTPS) - eased in over no less than this
// (ms) either way.
const ASIDE_FTPS = 7;
const ASIDE_LEAST = 200;
// DOWN ON THE FLOOR he takes up as much of it as he is long: everybody on
// his feet round him, not over him - no nearer than this (feet) to any of him
// from his head to his feet. (But for the one on his way to pull him up, this
// long before he does, ms.)
const LAID_MIN = 1.3;
// (On his way down, his hips still higher than this, feet, he is a man on his
// feet among others yet: the man who knocked him over was put off him a foot
// and more as he hit him, in the air, for where his legs would be.)
const LAID_HIPS = 2;
const TO_HIM = 900;
// (Anybody this near his hips may be.)
const LAID_NEAR = 6;
// (How many goes: a step aside can take a man into a third, and his into
// a fourth - each go after the first only where the last moved somebody.)
const ROUNDS = 6;
// (Run together: two stretches of the same two this near in time, ms.)
const JOIN_MS = 150;
// (A step aside lasting longer than a nudge may - see NUDGE_LONGEST in
// evaluate.ts - is laid in pieces this long, ms.)
const PIECE = 10000;
// THE BALL: no nearer a man's middle, across the floor, than his shoulder,
// his arm at his side and the ball's own half (feet - the way a pass can
// go by a body: see learned/overTop.ts passWay) - wherever its bottom is
// under the top of his head and his hair over it (OVER_CLEAR: as high as a
// pass over the top goes over him). Looked at every BALL_LOOK ms of its
// flight (it goes a step's worth of feet in a look), but not while it is
// still in either man's hands or reach (OVER_ENDS, from his middle).
const TYPICAL = bodyOf();
export const BALL_ROOM = TYPICAL.shoulderW + TYPICAL.upperR + BALL_R;
// (In his hands doing nothing that says otherwise: as a catch has them, this
// far through it.)
const HANDS_PLAIN = 0.45;
// (Past BALL_ROOM, as far again as his hands may have the ball off to the
// side of that, ft: kept that far off it, he is clear of it however they
// have it.)
const BALL_MARGIN = 0.3;
const BALL_HOLD = 100;
const BALL_HAIR = 0.05;
// (Anybody this much further off the way it goes, worked out from how each
// holds it, may be in its way as it is drawn: see ballRuns.)
const BALL_GUESS = 0.6;
// (And this much, worked out from how he is posed with it: see nearEnough.)
const BALL_NEAR = 0.25;
const BALL_LOOK = 10;
// (Nobody this near the line from the one man's middle to the other's, ft,
// is anywhere near it: see ballRuns.)
const BALL_ROUGH = BALL_ROOM + 2;

// Not two men meant to be up against each other: dapping up, hugging, one
// pulling the other up off the floor (see evaluate.ts EMBRACES), bumping
// chests.
const TOGETHER_ON_PURPOSE = new Set<AnimName>([...EMBRACES, "chestBump"]);
// Where he is, he is: his own shot, going up for the ball or a hand at it,
// the ball in his hands or coming to them - or down on the floor, sat or
// knelt there (anybody else goes round him, not over him).
const STAYS = new Set<AnimName>([
	"fall",
	"dunkedOn",
	"takeCharge",
	"chargeDown",
	"offFeet",
	"sitFloor",
	"hurt",
	"hurtKnee",
	"hurtAnkle",
	"hurtHead",
	"hurtHand",
	"hurtArm",
	"kneel",
	"kneelDown",
	"kneelLap",
	"kneelShy",
	"kneelShoot",
	"sit",
	"chairDown",
	"chairSit",
	"chairUp",
	"shoot",
	"setShot",
	"heave",
	"fade",
	"hook",
	"layup",
	"fingerRoll",
	"layupClutch",
	"layupHop",
	"floater",
	"powerLayup",
	"scoop",
	"reverseLayup",
	"euroStep",
	"spinMove",
	"stepBack",
	"dunk",
	"dunk1",
	"dunkPump",
	"dunkPump1",
	"tomahawk",
	"windmill",
	"catch",
	"rebound",
	"board",
	"snatch",
	"pickup",
	"tipShot",
	"tip",
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"poke",
	"strip",
]);
// Set where he is for a teammate.
const SET = new Set<AnimName>(["screen", "postUp"]);
// In it with the other man.
const IN_IT = new Set<AnimName>([
	"boxOut",
	"fight",
	"bump",
	"getOver",
	"contest",
	"contestTwo",
	"contestFace",
	"reach",
	"hack",
]);
// (The ball coming to him this soon, ms: his hands out for it where he is.)
const BALL_COMING = 400;

// WHAT STANDS ROUND THE FLOOR (geometry.ts BLOCKS: the scorer's table, the
// baskets' stands) is as solid: nobody's middle nearer its side than this
// (feet), he the one to step off it - a man chasing down a ball along the
// table's front ran the length of it, inside it.
const BLOCK_ROOM = 0.8;
// (None of them this near any of the floor, feet.)
const BLOCK_FROM = Math.min(-TABLE_Y, STANCHION_FRONT) - BLOCK_ROOM;

// AN OFFICIAL WITH THE BALL in his hands (geometry.ts officialWith) holds his
// ground: a man on his way anywhere goes round him, this far off (feet).
const OFFICIAL_ROOM = 1.6;

type Run = {
	a: Track;
	// (None: the ball, an official with it, or what stands round the floor.)
	b: Track | undefined;
	t0: number;
	t1: number;
	// The most they are into each other, feet.
	most: number;
	// From b to a, summed over the run (the way a is to be pushed).
	ux: number;
	uy: number;
	// b's way over it, summed (for two right on each other).
	vx: number;
	vy: number;
	// How much of it each takes.
	wa: number;
	wb: number;
	// (Going by each other: bent round, see BY_FTPS.)
	by?: boolean;
};

// What a man is doing at t (the first of his acts going on then).
const doingAt = (tr: Track, t: number): AnimName | undefined =>
	actOf(tr, t)?.anim;
// His hands on the rim at t, a dunk's hang: he is where the rim has him.
const onRimAt = (tr: Track, t: number): boolean => {
	const a = actOf(tr, t);
	return (
		a?.rim !== undefined &&
		a.t1 > a.t0 &&
		keyAt(a.rim.grip, (t - a.t0) / (a.t1 - a.t0)) > 0
	);
};
const actOf = (tr: Track, t: number): Act | undefined => {
	const acts = tr.acts;
	let lo = 0;
	let hi = acts.length - 1;
	let k = -1;
	while (lo <= hi) {
		const m = (lo + hi) >> 1;
		if (acts[m]!.t0 <= t) {
			k = m;
			lo = m + 1;
		} else {
			hi = m - 1;
		}
	}
	for (let i = k; i >= 0; i--) {
		const a = acts[i]!;
		if (a.t1 > t) {
			return a;
		}
		if (t - a.t0 > 8000) {
			break;
		}
	}
	return undefined;
};

// Every man kept off every other, from `from` on (a part of the game staged
// on its own: nothing before it touched). How many steps aside it took.
export const keepBodiesSolid = (
	tl: CourtTimeline,
	from = -Infinity,
): number => {
	const t0 = Math.max(0, from);
	const T = tl.end;
	const tracks = [...tl.tracks.values()].filter(
		(tr) =>
			tr.pid >= 0 &&
			tr.shown.some(
				([t, on], k) => on && t < T && (tr.shown[k + 1]?.[0] ?? Infinity) > t0,
			),
	);
	const N = tracks.length;
	const n = Math.max(0, Math.floor((T - t0) / BODY_STEP) + 1);
	if (N < 2 || n === 0) {
		return 0;
	}
	const ball: readonly BallSeg[] = tl.ball;
	// Who has it at t, and who it is coming to by t + BALL_COMING.
	const ballAt = (t: number): { holder?: number; coming?: number } => {
		let lo = 0;
		let hi = ball.length - 1;
		let k = -1;
		while (lo <= hi) {
			const m = (lo + hi) >> 1;
			if (ball[m]!.t0 <= t) {
				k = m;
				lo = m + 1;
			} else {
				hi = m - 1;
			}
		}
		const s = ball[k];
		if (!s) {
			return {};
		}
		if (s.kind === "hold") {
			return { holder: s.pid };
		}
		if (s.kind === "fly" && "pid" in s.to && s.t1 - t <= BALL_COMING) {
			return { coming: s.to.pid };
		}
		return {};
	};
	const stays = (
		tr: Track,
		t: number,
		at: { holder?: number; coming?: number },
	) => {
		if (tr.pid === at.holder || tr.pid === at.coming) {
			return 3;
		}
		const a = doingAt(tr, t);
		if (a === undefined) {
			return 0;
		}
		return STAYS.has(a) ? 3 : SET.has(a) ? 2 : IN_IT.has(a) ? 1 : 0;
	};
	const heldAt = (
		tr: Track,
		t: number,
		at: { holder?: number; coming?: number },
	) => (onRimAt(tr, t) ? 5 : jumpingAt(tr, t) ? 4 : stays(tr, t, at));
	// Where each is at each look (NaN: not on the floor) - looked at again
	// only where a step aside has moved him.
	const X = tracks.map(() => new Float32Array(n));
	const Y = tracks.map(() => new Float32Array(n));
	// (Each look written here first: nothing made for it.)
	const p: Pt = { x: 0, y: 0 };
	const look = (i: number, s0: number, s1: number) => {
		const tr = tracks[i]!;
		const x = X[i]!;
		const y = Y[i]!;
		for (let s = s0; s < s1; s++) {
			const on = floorSpotTo(tr, t0 + s * BODY_STEP, p);
			x[s] = on ? p.x : Number.NaN;
			y[s] = on ? p.y : Number.NaN;
		}
	};
	whileStill(() => {
		for (let i = 0; i < N; i++) {
			look(i, 0, n);
		}
	});
	// How quick i and j go against each other at look s (feet a second).
	const against = (i: number, j: number, s: number): number => {
		const a = Math.max(0, s - 2);
		const b = Math.min(n - 1, s + 2);
		const dx = X[i]![b]! - X[j]![b]! - X[i]![a]! + X[j]![a]!;
		const dy = Y[i]![b]! - Y[j]![b]! - Y[i]![a]! + Y[j]![a]!;
		const v = Math.sqrt(dx * dx + dy * dy) / (((b - a) * BODY_STEP) / 1000);
		// (NaN - one not on the floor yet, or any more.)
		return v > 0 ? v : 0;
	};
	// (Their own business how near: a shot, a ball gone for, a screen, a
	// box-out - and the ball handed from one to another of a side.)
	const goesBy = (
		a: Track,
		b: Track,
		t: number,
		at: { holder?: number; coming?: number },
	): boolean => {
		const its = (tr: Track) => tr.pid === at.holder || tr.pid === at.coming;
		if (a.team === b.team && (its(a) || its(b))) {
			return false;
		}
		const busy = (tr: Track) => {
			const d = doingAt(tr, t);
			return (
				(d !== undefined && (STAYS.has(d) || SET.has(d) || IN_IT.has(d))) ||
				jumpingAt(tr, t)
			);
		};
		return !busy(a) && !busy(b);
	};
	const index = new Map(tracks.map((tr, i) => [tr, i]));
	// (Each man down, at each look: his head and his feet from his hips.)
	const laid = new Map<number, ReturnType<typeof liesOut>>();
	for (let i = 0; i < N; i++) {
		const tr = tracks[i]!;
		for (const a of tr.acts) {
			if (!a.fell || a.t1 <= t0 || a.t0 >= T) {
				continue;
			}
			const k = legsOf(tl, tr.pid);
			const s1 = Math.min(n - 1, Math.floor((a.t1 - t0) / BODY_STEP));
			for (
				let s = Math.max(0, Math.ceil((a.t0 - t0) / BODY_STEP));
				s <= s1;
				s++
			) {
				const into = t0 + s * BODY_STEP - a.t0;
				if (hipsAt(a.fell, into) < LAID_HIPS) {
					laid.set(i * n + s, liesOut(a, into, k));
				}
			}
		}
	}
	// (The nearest of the man down, `i`, to him at (x, y): from it to him.)
	const off: Pt = { x: 0, y: 0 };
	const offHim = (i: number, s: number, x: number, y: number) => {
		const l = laid.get(i * n + s)!;
		const px = x - X[i]![s]!;
		const py = y - Y[i]![s]!;
		let least = Infinity;
		for (const q of [l.head, ...l.feet]) {
			const L = q.x * q.x + q.y * q.y;
			const u = L > 0 ? Math.max(0, Math.min(1, (px * q.x + py * q.y) / L)) : 0;
			const dx = px - q.x * u;
			const dy = py - q.y * u;
			const d = dx * dx + dy * dy;
			if (d < least) {
				least = d;
				off.x = dx;
				off.y = dy;
			}
		}
	};
	const pullsUp = (tr: Track, t: number) =>
		tr.acts.some((a) => a.anim === "helpUp" && a.t0 > t && a.t0 < t + TO_HIM);
	// Every pass from one man to a man of his own side: its pieces in the
	// air (two, off the floor) - and, each go, its way as it goes.
	type Flight = {
		from: number;
		to: number;
		legs: { t0: number; t1: number }[];
		// (Off the floor here, between them.)
		bounce?: Pt3;
		// (Where it leaves the one's hands, and comes into the other's, as
		// drawn - once worked out.)
		exA?: Pt3;
		exB?: Pt3;
	};
	const flights: Flight[] = [];
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		if (s.kind !== "fly" || !("pid" in s.from) || s.t0 < t0 || s.t1 > T) {
			continue;
		}
		const after = ball[k + 1];
		const last =
			!("pid" in s.to) && after?.kind === "fly" && after.t0 === s.t1
				? after
				: s;
		if (last.kind !== "fly" || !("pid" in last.to)) {
			continue;
		}
		const a = tl.tracks.get(s.from.pid);
		const b = tl.tracks.get(last.to.pid);
		const from = a && index.get(a);
		const to = b && index.get(b);
		if (from === undefined || to === undefined || a!.team !== b!.team) {
			continue;
		}
		flights.push({
			from,
			to,
			...(last === s ? {} : { bounce: s.to as Pt3 }),
			legs:
				last === s
					? [{ t0: s.t0, t1: s.t1 }]
					: [
							{ t0: s.t0, t1: s.t1 },
							{ t0: last.t0, t1: last.t1 },
						],
		});
	}
	// The top of each man's head, as tall as he is drawn (his own height, as
	// the possession sim has it; or a man of ordinary height).
	const bodies = new Map<number, Body>();
	const build = tracks.map((tr) => {
		const inches = tl.gaits?.get(tr.pid)?.inches;
		let b = inches === undefined ? TYPICAL : bodies.get(inches);
		if (!b) {
			b = bodyOf(inches);
			bodies.set(inches!, b);
		}
		return b;
	});
	const crown = build.map((b) => overheadHeights(b).crown);
	const byPid = new Map(tracks.map((tr, i) => [tr.pid, build[i]!]));
	const bodyFor = (pid: number) => byPid.get(pid) ?? TYPICAL;
	// Where the ball is, going from the one man's hands to the other's: in
	// his hands as what he is doing has them - the pass he throws it with, the
	// catch he takes it in, the finish he takes it into (see handsSpot) - out
	// in front of him the way he faces (on the move, often not at the other
	// man), and up and down under gravity between, as it goes (see ballOn in
	// evaluate.ts).
	const handsAt = (i: number, x: number, y: number, t: number): Pt3 => {
		const tr = tracks[i]!;
		const a = actOf(tr, t);
		const anim: AnimName | undefined =
			a === undefined
				? undefined
				: a.anim === "catch" && a.catchAt
					? CATCH_SHOWN[a.catchAt]
					: a.anim === "pass" && a.outlet
						? "passOutlet"
						: a.lobbed === undefined
							? a.anim
							: lobbedShown(a.anim);
		const h =
			a === undefined || anim === undefined
				? handsSpot(build[i]!, "catch", HANDS_PLAIN)
				: handsSpot(build[i]!, anim, (t - a.t0) / Math.max(1, a.t1 - a.t0));
		// (The ball's middle a ball's width out past his hands - out of the
		// one hand, out to that side of him: see passHands.ts.)
		const out = h.f + BALL_R;
		const side = letSide(a);
		const yaw = yawTarget(tl, tr, t);
		const c = Math.cos(yaw);
		const s = Math.sin(yaw);
		return {
			x: x + c * out - s * side,
			y: y + s * out + c * side,
			z: h.u,
		};
	};
	// Each man the ball goes through on its way from a to b (within extra of
	// it, too), and how far across its way takes him clear of it.
	const lookAt = (
		f: Flight,
		P0: Pt3,
		P1: Pt3,
		only: Uint8Array | undefined,
		extra: number,
	): Map<number, Run> => {
		const legs = f.legs;
		const T0 = legs[0]!.t0;
		const T1 = legs.at(-1)!.t1;
		const B = f.bounce;
		const pieces: { t0: number; t1: number; a: Pt3; b: Pt3 }[] = B
			? [
					{ ...legs[0]!, a: P0, b: B },
					{ ...legs[1]!, a: B, b: P1 },
				]
			: [{ t0: T0, t1: T1, a: P0, b: P1 }];
		const runs = new Map<number, Run>();
		for (const g of pieces) {
			const Tg = (g.t1 - g.t0) / 1000;
			if (Tg <= 0) {
				continue;
			}
			const vz = (g.b.z - g.a.z) / Tg + 0.5 * GRAVITY * Tg;
			const L = Math.hypot(g.b.x - g.a.x, g.b.y - g.a.y);
			// (Across its way, to its left - none, the ball going straight up
			// or down: off it the way he is from it, below.)
			const cx = L > 1e-6 ? -(g.b.y - g.a.y) / L : 0;
			const cy = L > 1e-6 ? (g.b.x - g.a.x) / L : 0;
			for (let t = g.t0; t <= g.t1; t += BALL_LOOK) {
				const tau = (t - g.t0) / 1000;
				const u = tau / Tg;
				const bx = g.a.x + (g.b.x - g.a.x) * u;
				const by = g.a.y + (g.b.y - g.a.y) * u;
				const bz = g.a.z + vz * tau - 0.5 * GRAVITY * tau * tau;
				const sf = (t - t0) / BODY_STEP;
				const s0 = Math.floor(sf);
				if (s0 < 0 || s0 + 1 >= n) {
					continue;
				}
				const w = sf - s0;
				const xAt = (i: number) =>
					X[i]![s0]! + (X[i]![s0 + 1]! - X[i]![s0]!) * w;
				const yAt = (i: number) =>
					Y[i]![s0]! + (Y[i]![s0 + 1]! - Y[i]![s0]!) * w;
				if (
					Math.hypot(bx - xAt(f.from), by - yAt(f.from)) < OVER_ENDS ||
					Math.hypot(bx - xAt(f.to), by - yAt(f.to)) < OVER_ENDS
				) {
					continue;
				}
				for (let i = 0; i < N; i++) {
					if (i === f.from || i === f.to || (only && !only[i])) {
						continue;
					}
					const dx = xAt(i) - bx;
					const dy = yAt(i) - by;
					// (NaN - not on the floor - is never nearer.)
					if (
						!(dx * dx + dy * dy < (BALL_ROOM + BALL_MARGIN + extra) ** 2) ||
						bz - BALL_R >= crown[i]! + OVER_CLEAR
					) {
						continue;
					}
					const tr = tracks[i]!;
					if (stays(tr, t, {}) >= 3) {
						continue;
					}
					let r = runs.get(i);
					if (!r) {
						r = {
							a: tr,
							b: undefined,
							t0: t,
							t1: t,
							most: 0,
							ux: 0,
							uy: 0,
							vx: 0,
							vy: 0,
							wa: 0,
							wb: 3,
						};
						runs.set(i, r);
					}
					// Stepped across its way, out as far as takes him clear of it
					// there: as far beside its line as it is round from him -
					// along its way from him, less.
					const along = dx * cy - dy * cx;
					const across = dx * cx + dy * cy;
					const room = BALL_ROOM + BALL_MARGIN;
					r.t1 = t;
					r.most = Math.max(
						r.most,
						Math.sqrt(Math.max(0, room * room - along * along)) -
							Math.abs(across),
					);
					// (Off to the side of it he is on - right on it, the same
					// side every time for the same man.)
					const side = Math.sign(across) || (tr.pid % 2 ? 1 : -1);
					if (L > 1e-6) {
						r.ux += cx * side;
						r.uy += cy * side;
					} else {
						const d = Math.hypot(dx, dy);
						r.ux += d > 1e-6 ? dx / d : side;
						r.uy += d > 1e-6 ? dy / d : 0;
					}
				}
			}
		}
		return runs;
	};
	const ballRuns = (f: Flight, only: Uint8Array | undefined, out: Run[]) => {
		const legs = f.legs;
		const T0 = legs[0]!.t0;
		const T1 = legs.at(-1)!.t1;
		if (T1 - T0 < BALL_LOOK) {
			return;
		}
		// (Worked out exactly only with a man anywhere near it: from the one
		// man's middle to the other's, give or take his hands out in front.)
		const s0 = Math.max(0, Math.floor((T0 - t0) / BODY_STEP));
		const s1 = Math.min(n - 1, Math.ceil((T1 - t0) / BODY_STEP));
		const at = (i: number, t: number, xs: Float32Array[]) => {
			const sf = Math.min(n - 1, Math.max(0, (t - t0) / BODY_STEP));
			const a = Math.floor(sf);
			const b = Math.min(n - 1, a + 1);
			return xs[i]![a]! + (xs[i]![b]! - xs[i]![a]!) * (sf - a);
		};
		const fx = at(f.from, T0, X);
		const fy = at(f.from, T0, Y);
		const tx = at(f.to, T1, X);
		const ty = at(f.to, T1, Y);
		let near = false;
		for (let s = s0; s <= s1 && !near; s++) {
			const u = s1 > s0 ? (s - s0) / (s1 - s0) : 0;
			const wx = fx + (tx - fx) * u;
			const wy = fy + (ty - fy) * u;
			for (let i = 0; i < N; i++) {
				if (i === f.from || i === f.to || (only && !only[i])) {
					continue;
				}
				const dx = X[i]![s]! - wx;
				const dy = Y[i]![s]! - wy;
				if (dx * dx + dy * dy < BALL_ROUGH * BALL_ROUGH) {
					near = true;
					break;
				}
			}
		}
		if (!near) {
			return;
		}
		// Where it is, as near as a look at how each holds it tells - and, by
		// the end of its way a man is anywhere near that, as he is posed with it
		// (dearer: kept, as long as the man there is not moved as he throws it or
		// takes it).
		const A = f.exA ?? handsAt(f.from, fx, fy, T0);
		const B = f.exB ?? handsAt(f.to, tx, ty, T1);
		const exact = f.exA !== undefined && f.exB !== undefined;
		let runs = lookAt(f, A, B, only, exact ? BALL_NEAR : BALL_GUESS);
		if (!exact && runs.size > 0) {
			const half = (T0 + T1) / 2;
			for (const r of runs.values()) {
				if (r.t0 < half && f.exA === undefined) {
					f.exA = nearEnough(() => ballLetGoAt(tl, T0, bodyFor));
				}
				if (r.t1 >= half && f.exB === undefined) {
					f.exB = nearEnough(() => evalBall(tl, T1, bodyFor));
				}
			}
			runs = lookAt(f, f.exA ?? A, f.exB ?? B, only, BALL_NEAR);
		}
		// (Held over a little either side of it going by: drawn, it goes by
		// him a moment sooner or later than worked out here.)
		// (And a hair past clear: stepped out to just clear, his steps
		// smoothed through may leave him a hair short of it.)
		for (const r of runs.values()) {
			r.t0 -= BALL_HOLD;
			r.t1 += BALL_HOLD;
			r.most += BALL_HAIR;
		}
		out.push(...runs.values());
	};
	// (The officials with the ball, when: from it on its way to one of them.)
	const officials: { t0: number; t1: number; at: Pt }[] = [];
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		const next = ball[k + 1];
		const till = next?.t0 ?? T;
		const p =
			s.kind === "rest"
				? s.at
				: s.kind === "fly" && !("pid" in s.to)
					? s.to
					: undefined;
		if (!p || till <= Math.max(t0, s.kind === "fly" ? s.t1 : s.t0)) {
			continue;
		}
		const to =
			next?.kind === "fly" && !("pid" in next.to) ? next.to : undefined;
		const at = officialWith(p, to);
		if (at) {
			officials.push({ t0: s.t0, t1: till, at });
		}
	}
	const officialAt = (t: number): Pt | undefined =>
		officials.find((o) => t >= o.t0 && t < o.t1)?.at;
	let steps = 0;
	const touched = new Set<Track>();
	// The steps aside each man has been given here, and how far all of them
	// he would be on his way over for, or back from, at once with one of `len`
	// from t0 to t1 take him, it and all.
	const asides = new Map<Track, (Nudge & { ramp: number })[]>();
	const rampFor = (len: number) =>
		Math.max(ASIDE_LEAST, (1.5 * len * 1000) / ASIDE_FTPS);
	const withHis = (
		tr: Track | undefined,
		len: number,
		t0: number,
		t1: number,
	): number => {
		if (!tr || len <= 0) {
			return 0;
		}
		const r = rampFor(len);
		let all = len;
		for (const o of asides.get(tr) ?? []) {
			// (Both of them going over, or back, at some moment.)
			const both = (a: number, b: number) =>
				(o.t0 < b && o.t0 + o.ramp > a) || (o.t1 - o.ramp < b && o.t1 > a);
			if (both(t0 - r, t0) || both(t1, t1 + r)) {
				all += Math.hypot(o.dx, o.dy);
			}
		}
		return all;
	};
	// (The first go looks at everybody everywhere; each after it only at the
	// men just stepped aside, where they were.)
	let moved: Uint8Array | undefined;
	let where: Uint8Array | undefined;
	for (let round = 0; round < ROUNDS; round++) {
		const open = new Map<number, Run>();
		const done: Run[] = [];
		const close = (key: number) => {
			const r = open.get(key);
			if (r) {
				open.delete(key);
				done.push(r);
			}
		};
		// (Man i `into` something that does not give way, the k'th there is of
		// them, at look s: out of it this way.)
		const offFixed = (
			i: number,
			s: number,
			k: number,
			ux: number,
			uy: number,
			into: number,
		) => {
			const t = t0 + s * BODY_STEP;
			const key = N * N + i * (BLOCKS.length + 1) + k;
			let r = open.get(key);
			if (r && t - r.t1 > JOIN_MS) {
				close(key);
				r = undefined;
			}
			if (!r) {
				r = {
					a: tracks[i]!,
					b: undefined,
					t0: t,
					t1: t,
					most: 0,
					ux: 0,
					uy: 0,
					vx: 0,
					vy: 0,
					wa: 0,
					wb: 3,
				};
				open.set(key, r);
			}
			r.t1 = t;
			r.most = Math.max(r.most, into + BODY_MARGIN);
			r.ux += ux;
			r.uy += uy;
			if (s + 1 < n && !Number.isNaN(X[i]![s + 1]!)) {
				r.vx += X[i]![s + 1]! - X[i]![s]!;
				r.vy += Y[i]![s + 1]! - Y[i]![s]!;
			}
		};
		for (let s = 0; s < n; s++) {
			if (where && !where[s]) {
				continue;
			}
			const t = t0 + s * BODY_STEP;
			let at: { holder?: number; coming?: number } | undefined;
			const official = officialAt(t);
			for (let i = 0; i < N; i++) {
				const xi = X[i]![s]!;
				if (Number.isNaN(xi)) {
					continue;
				}
				const yi = Y[i]![s]!;
				if (xi < -BLOCK_FROM || xi > COURT_W + BLOCK_FROM || yi < -BLOCK_FROM) {
					for (const [k, b] of BLOCKS.entries()) {
						const out = outOfBlock(b, xi, yi, BLOCK_ROOM);
						if (out) {
							const d = Math.abs(out.x) + Math.abs(out.y);
							offFixed(i, s, k, out.x / d, out.y / d, d);
						}
					}
				}
				if (official) {
					const dx = xi - official.x;
					const dy = yi - official.y;
					const d = Math.hypot(dx, dy);
					if (d < OFFICIAL_ROOM) {
						offFixed(
							i,
							s,
							BLOCKS.length,
							d > 0.05 ? dx / d : 0,
							d > 0.05 ? dy / d : 0,
							OFFICIAL_ROOM - d,
						);
					}
				}
				for (let j = i + 1; j < N; j++) {
					if (moved && !moved[i] && !moved[j]) {
						continue;
					}
					let dx = xi - X[j]![s]!;
					let dy = yi - Y[j]![s]!;
					// (NaN - not on the floor - is never nearer.)
					if (!(dx * dx + dy * dy < LAID_NEAR * LAID_NEAR)) {
						continue;
					}
					const A = tracks[i]!;
					const B = tracks[j]!;
					let min = BODY_MIN;
					let downA = false;
					let downB = false;
					if (laid.size > 0) {
						downA = laid.has(i * n + s);
						downB = laid.has(j * n + s);
						if (downB && !downA && !pullsUp(A, t)) {
							offHim(j, s, xi, yi);
							dx = off.x;
							dy = off.y;
							min = LAID_MIN;
						} else if (downA && !downB && !pullsUp(B, t)) {
							offHim(i, s, X[j]![s]!, Y[j]![s]!);
							dx = -off.x;
							dy = -off.y;
							min = LAID_MIN;
						}
					}
					// (Once, before anybody is moved: bent round as they would have
					// gone by, not round that again.)
					let wide = 0;
					if (
						round === 0 &&
						min === BODY_MIN &&
						dx * dx + dy * dy < (BODY_MIN + BY_WIDE) ** 2
					) {
						const q = (against(i, j, s) - BY_FROM) / (BY_FULL - BY_FROM);
						if (
							q > 0 &&
							dx * dx + dy * dy < (BODY_MIN + BY_WIDE * Math.min(1, q)) ** 2 &&
							goesBy(A, B, t, (at ??= ballAt(t)))
						) {
							wide = Math.min(1, q);
						}
					}
					if (!(wide > 0) && !(dx * dx + dy * dy < min * min)) {
						continue;
					}
					const da = doingAt(A, t);
					const db = doingAt(B, t);
					if (
						(da !== undefined && TOGETHER_ON_PURPOSE.has(da)) ||
						(db !== undefined && TOGETHER_ON_PURPOSE.has(db))
					) {
						continue;
					}
					at ??= ballAt(t);
					const d = Math.sqrt(dx * dx + dy * dy);
					const key = i * N + j;
					let r = open.get(key);
					if (r && t - r.t1 > JOIN_MS) {
						close(key);
						r = undefined;
					}
					if (!r) {
						r = {
							a: A,
							b: B,
							t0: t,
							t1: t,
							most: 0,
							ux: 0,
							uy: 0,
							vx: 0,
							vy: 0,
							wa: 0,
							wb: 0,
						};
						open.set(key, r);
					}
					r.t1 = t;
					if (wide > 0) {
						const least = BODY_MIN + BY_LEAST * wide;
						const most = BODY_MIN + BY_WIDE * wide;
						r.most = Math.max(r.most, least - (least * d) / most);
						r.by = true;
					}
					r.most = Math.max(r.most, min + BODY_MARGIN - d);
					if (d > 0.05) {
						r.ux += dx / d;
						r.uy += dy / d;
					}
					if (s + 1 < n && !Number.isNaN(X[j]![s + 1]!)) {
						r.vx += X[j]![s + 1]! - X[j]![s]!;
						r.vy += Y[j]![s + 1]! - Y[j]![s]!;
					}
					// Who stays, over the run: the most either is ever set on it.
					// A grounded player can step around a jump. An airborne
					// player cannot change direction until touchdown - and one
					// hanging on the rim is held where he is by it: a man up
					// beside him comes off him, not him off the iron (a dunker
					// up from round the side of it, eased half the way off a
					// man going up under him, had a hand through the glass).
					r.wa = Math.max(r.wa, downA ? 5 : heldAt(A, t, at));
					r.wb = Math.max(r.wb, downB ? 5 : heldAt(B, t, at));
				}
			}
			// (Done with, those not on each other any more.)
			if (s % 4 === 0) {
				for (const [key, r] of open) {
					if (t - r.t1 > JOIN_MS) {
						close(key);
					}
				}
			}
		}
		done.push(...open.values());
		open.clear();
		// Off the ball's way: each man it would go through, all of the
		// stepping aside his (the ball's is never), across its way to the
		// side he is on.
		// (A pass whose thrower or catcher was moved goes another way now:
		// looked at again for everybody.)
		for (const f of flights) {
			ballRuns(
				f,
				moved && !moved[f.from] && !moved[f.to] ? moved : undefined,
				done,
			);
		}
		if (done.length === 0) {
			break;
		}
		const nowMoved = new Uint8Array(N);
		const nowWhere = new Uint8Array(n);
		const again: [number, number, number][] = [];
		for (const r of done) {
			// The way apart: b to a, or - right through each other - across
			// the way b goes (the same side every time for the same two).
			let ux = r.ux;
			let uy = r.uy;
			let u = Math.hypot(ux, uy);
			const v = Math.hypot(r.vx, r.vy);
			if ((r.b || v > 0) && u / ((r.t1 - r.t0) / BODY_STEP + 1) < 0.3) {
				// (Through one who holds his ground: to the side of him he is on, if
				// only just.)
				const side = r.b
					? r.a.pid > r.b.pid
						? 1
						: -1
					: r.uy * r.vx - r.ux * r.vy < 0
						? -1
						: 1;
				ux = v > 1e-3 ? (-r.vy / v) * side : 0;
				uy = v > 1e-3 ? (r.vx / v) * side : side;
				u = Math.hypot(ux, uy);
			}
			// (Every way he was off it cancelling out - off one side of the
			// ball's way as much as the other: no way apart to go.)
			if (!(u > 1e-9)) {
				continue;
			}
			ux /= u;
			uy /= u;
			// Who gives way: the less set on where he is, all of it - the same,
			// each of them, the heavier the less (see heavy.ts).
			const shareA =
				r.wa === r.wb
					? r.b
						? givesWay(tl, r.a.pid, r.b.pid)
						: 0.5
					: r.wa < r.wb
						? 1
						: 0;
			const len = r.most;
			// (All a man is being stepped aside just then, this on top, at no
			// more than ASIDE_FTPS - not each of them at it: round a man down on
			// the floor and the men round him he was off five ways in a quarter
			// of a second, over at 20 ft/s and more on top of his run.)
			// (As slow as that as the part's start leaves room for.)
			const ramp = Math.max(
				rampFor(len),
				Math.min(
					r.t0 - from,
					rampFor(
						Math.max(
							withHis(r.a, shareA * len, r.t0, r.t1),
							withHis(r.b, (1 - shareA) * len, r.t0, r.t1),
							(len * ASIDE_FTPS) / BY_FTPS,
						),
					),
				),
			);
			const n0 = r.t0 - ramp;
			const n1 = r.t1 + ramp;
			// (Not back into a part of the game staged already.)
			if (n0 < from) {
				continue;
			}
			const add = (
				tr: Track | undefined,
				share: number,
				sx: number,
				sy: number,
			) => {
				if (!tr || share <= 0) {
					return;
				}
				const dx = sx * len * share;
				const dy = sy * len * share;
				const list = (tr.nudges ??= []);
				const i = index.get(tr)!;
				const anew = (a: number, b: number) => {
					const s0 = Math.max(0, Math.floor((a - t0) / BODY_STEP));
					const s1 = Math.min(n, Math.ceil((b - t0) / BODY_STEP) + 1);
					nowWhere.fill(1, s0, s1);
					again.push([i, s0, s1]);
				};
				// (Those he was on already, going over with this: as slowly.)
				const his = asides.get(tr) ?? [];
				for (const o of his) {
					const more = ramp - o.ramp;
					if (more > 0 && o.t0 < n1 && o.t1 > n0 && o.t0 - more >= from) {
						o.t0 -= more;
						o.t1 += more;
						o.ramp = ramp;
						anew(o.t0, o.t1);
					}
				}
				// (In pieces no longer than a nudge lasts - each going as the
				// next comes, so together they hold him over all the way.)
				let a = n0;
				while (n1 - a > PIECE) {
					const b = a + PIECE - ramp;
					list.push({ t0: a, t1: b + ramp, dx, dy, ramp });
					a = b;
				}
				const last = { t0: a, t1: n1, dx, dy, ramp };
				list.push(last);
				if (a === n0) {
					his.push(last);
					asides.set(tr, his);
				}
				touched.add(tr);
				steps++;
				nowMoved[i] = 1;
				anew(n0, n1);
			};
			add(r.a, shareA, ux, uy);
			add(r.b, 1 - shareA, -ux, -uy);
		}
		for (const tr of touched) {
			tr.nudges!.sort((x, y) => x.t0 - y.t0);
		}
		// (A pass thrown or caught by a man just moved, as he throws or
		// catches it, goes another way now.)
		forgetTurns(tracks.filter((_, i) => nowMoved[i]));
		const movedAt = (i: number, t: number) => {
			const s = (t - t0) / BODY_STEP;
			return again.some(([j, s0, s1]) => j === i && s0 <= s && s <= s1);
		};
		for (const f of flights) {
			if (f.exA && movedAt(f.from, f.legs[0]!.t0)) {
				f.exA = undefined;
			}
			if (f.exB && movedAt(f.to, f.legs.at(-1)!.t1)) {
				f.exB = undefined;
			}
		}
		// (Where they are now, those moved - once their steps are in order.)
		whileStill(() => {
			for (const [i, s0, s1] of again) {
				look(i, s0, s1);
			}
		});
		moved = nowMoved;
		where = nowWhere;
	}
	forgetTurns(touched);
	return steps;
};
