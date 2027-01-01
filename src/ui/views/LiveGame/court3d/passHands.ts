import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { BALL_R } from "./geometry.ts";
import {
	facingAt,
	floorSpotTo,
	forgetTurns,
	whileStill,
	yawTarget,
} from "./evaluate.ts";
import { FLAIR_SIDES, type Level, throwsItShowy } from "./flair.ts";
import type { Pt } from "./geometry.ts";
import { LOB_WIND } from "./learned/lobs.ts";
import { PASS_AIR_LEAST } from "./learned/passAir.ts";
import {
	AROUND_LEAST,
	AROUND_ROOM,
	OVER_ENDS,
	OVER_LEAST,
	OVER_ROOM,
	overAirFor,
} from "./learned/overTop.ts";
import {
	type AnimName,
	bodyOf,
	OVERHEAD_LET,
	overheadHeights,
	PASS_LOADED,
} from "./poses.ts";

// WHICH HAND A PASS LEAVES, AND FROM WHERE. A pass not up over the top goes
// on a line from the ball as he lets it go to the other man's hands - and
// where he lets it go from is his to pick: out of both hands in front of
// him, pushed on out of the one hand, out at the end of his arm to that
// side, or straight out from his shoulder. NBA passers pick it by the men in
// the way (see AROUND in learned/overTop.ts): the ball taken out to the open
// side and thrown from there, past the man in front of him instead of into
// him - and thrown to the side he is throwing it to, not across himself, as
// he runs on another way. And with a man on the other one, he takes it out to
// the open side as well.
//
// Picked here for every pass of the game, whoever staged it, once all ten
// are where they end up: by how his body is really turned as it goes, and
// where everybody really is while it is on its way.

// Where the ball is as each lets it go (his own frame, ft: out in front of
// his middle, and to his right) - see poses.ts; done the other way round,
// to his left. And how much further a reach it is than out in front of him
// (as good as so many feet more room, to him).
type Let = {
	straight: AnimName;
	bounce: AnimName;
	f: number;
	s: number;
	reach: number;
};
export const LETS: readonly Let[] = [
	{ straight: "pass", bounce: "passBounce", f: 2.5, s: 0, reach: 0 },
	{
		straight: "passPush",
		bounce: "passBouncePush",
		f: 2.8,
		s: 0.9,
		reach: 0.1,
	},
	{
		straight: "passSide",
		bounce: "passBounceSide",
		f: 2.3,
		s: 1.85,
		reach: 0.25,
	},
	{
		straight: "passWide",
		bounce: "passBounceWide",
		f: 1.3,
		s: 2.45,
		reach: 0.4,
	},
];
// (How far out to his side the ball is as he lets it go - see solid.ts.)
const PLAIN_SIDES = LETS.flatMap((l): [AnimName, number][] => [
	[l.straight, l.s],
	[l.bounce, l.s],
]);
const SIDES = new Map<AnimName, number>([...PLAIN_SIDES, ...FLAIR_SIDES]);
// Where the other man takes it (ft, the same way): out in front of him, or
// reached for out to a side of him (catchSide in poses.ts).
const TAKEN = { f: 2.2, s: 0, reach: 0 } as const;
const TAKEN_SIDE = { f: 1.9, s: 1.2, reach: 0.15 } as const;
const TAKEN_AT = [0, 1, -1] as const;
export const letSide = (act: Act | undefined): number =>
	act
		? (act.anim === "catch"
				? act.catchAt === "side"
					? TAKEN_SIDE.s
					: 0
				: (SIDES.get(act.anim) ?? 0)) * (act.mirror === true ? -1 : 1)
		: 0;
// Thrown off to the side of where the ball is in front of him, past this far
// round (radians), it is across himself: each radian more as good as so
// much less room (ft).
const ACROSS_FROM = 0.7;
const ACROSS = 1.2;
// Not the hand he was dribbling with, picked up less than this long before
// (ms): over into the other one first (ft, as above).
const PICKED = 300;
const OTHER_HAND = 0.4;
// (As the director has him throw it already, unless there is this much in
// it, ft.)
const AS_IS = 0.15;
// (Nobody further off its way than AROUND_ROOM and this is in it, wherever
// he lets it go from, ft.)
const REACH_MOST = 3;
// Its end is the one man's this far along it, and the other's from as far
// back from where it is caught.
const IN_HALF = 0.7;
// Looked at every this far on its way (ft).
const LOOK = 0.7;
// The ball drawn back beside his hip, or out to his side, before he lets it
// go: as long as this, where he has had it in his hands for it (ms: film of
// NBA passers, 0.2 to 0.25 s) - let go this far through it.
const TAKE_OUT = 240;
const LET = 0.4;
// With less time than this for it (ms) it goes from where he holds it.
const LOAD_LEAST = 130;

const SHOWN_OFF = new Set<AnimName>(["passBehind", "passNoLook"]);
// (Off his dribble, in his hands this long before it goes, at the least - and
// no dribble shorter than this put down for it, ms.)
const PICK_UP = 150;
const BOUNCE_LEAST = 250;

// (Down at the floor, ft: not tipped on off a man's hand up there.)
const FLOOR = 1;

const FLAT = new Set<AnimName>(PLAIN_SIDES.map(([anim]) => anim));
// (Handed over, tossed back, thrown away: a flick from where he holds it.)
const PLAIN = new Set<AnimName>(["pass", "passBounce"]);

export const passHands = (
	tl: CourtTimeline,
	from = -Infinity,
	// How good each of them is at it: with it, the odd one is thrown with some
	// flair (see flair.ts).
	level?: Level,
): void => {
	const ball = tl.ball;
	const men = [...tl.tracks.values()];
	const at: Pt = { x: 0, y: 0 };
	const throws: {
		passer: Track;
		catcher: Track;
		act: Act;
		seg: BallSeg;
		t1: number;
	}[] = [];
	for (let i = 1; i < ball.length; i++) {
		const seg = ball[i]!;
		let had = ball[i - 1]!;
		if (
			seg.kind !== "fly" ||
			seg.t0 < from ||
			seg.dead ||
			!("pid" in seg.from) ||
			had.kind !== "hold" ||
			had.pid !== seg.from.pid
		) {
			continue;
		}
		// (Off the floor on its way: two pieces of it.)
		const on: BallSeg | undefined = "pid" in seg.to ? seg : ball[i + 1];
		if (
			on?.kind !== "fly" ||
			!("pid" in on.to) ||
			(!("pid" in seg.to) && seg.to.z > FLOOR)
		) {
			continue;
		}
		const passer = tl.tracks.get(seg.from.pid);
		const catcher = tl.tracks.get(on.to.pid);
		const act = passer?.acts.findLast(
			(a) =>
				(FLAT.has(a.anim) ||
					(level && (a.anim === "passOverhead" || SHOWN_OFF.has(a.anim)))) &&
				a.t0 < seg.t0 &&
				a.t1 > seg.t0,
		);
		if (
			!passer ||
			!catcher ||
			passer.team !== catcher.team ||
			!act ||
			act.outlet
		) {
			continue;
		}
		// (Laid as a fancy one before anybody was where he ends up: whether it is
		// one, and which, is picked here - see flair.ts.)
		if (SHOWN_OFF.has(act.anim)) {
			act.anim = "pid" in seg.to ? "pass" : "passBounce";
			delete act.mirror;
			if (floorSpotTo(catcher, on.t1, at)) {
				act.look = { x: at.x, y: at.y };
			}
		}
		// (Thrown straight out of his dribble: picked up for it first - never
		// gone from down by his knees, wherever the bounce has it then.)
		if (had.style === "dribble" && !had.move && !had.dead) {
			const up = seg.t0 - PICK_UP;
			const { t0, pid } = had;
			if (up - t0 >= BOUNCE_LEAST && up >= from) {
				had = { kind: "hold", t0: up, pid, style: "hold" };
				ball.splice(i, 0, had);
				i++;
			} else if (t0 >= from) {
				had = { kind: "hold", t0, pid, style: "hold" };
				ball[i - 1] = had;
			}
		}
		// The ball taken back, or out there, first, as long as he has had it in
		// his hands and nothing else of his is in the way of it - let go just
		// when it was. (Before which hand it leaves is picked: he starts to come
		// round to it that much sooner.)
		if (had.style === "hold" && act.anim !== "passOverhead") {
			const start = passer.acts.reduce(
				(m, a) => (a !== act && a.t0 < act.t0 && a.t1 > m ? a.t1 : m),
				Math.max(had.t0, seg.t0 - TAKE_OUT),
			);
			if (start < act.t0) {
				act.t0 = start;
				passer.acts.sort((a, b) => a.t0 - b.t0);
			}
		}
		throws.push({ passer, catcher, act, seg, t1: on.t1 });
	}
	// (Turned as they are now, by where they are and what they do now - and
	// not as they were kept from here on, the acts as they are left below.)
	forgetTurns(men);
	let i = 0;
	for (const { passer, catcher, act, seg, t1 } of throws) {
		// (Found going on: one over the top is one piece where a bounce was two.)
		i = ball.indexOf(seg, i);
		pick(tl, men, passer, catcher, act, i, seg.t0, t1, at, level);
	}
	for (const tr of men) {
		for (const act of tr.acts) {
			if (act.t1 > from && !act.clock && PLAIN.has(act.anim)) {
				loaded(act, act.t0 + LET * (act.t1 - act.t0));
			}
		}
	}
	forgetTurns(men);
};

// UP OVER THEM. Which way a pass goes is picked as it is laid (see passWay in
// learned/overTop.ts), by the straight way from the one man to the other -
// before he has come round to throw it, and before the men in its way are
// where they end up. Turned as he is, a man right there and every hand he
// could let it go from still sending it into him, he does what an NBA passer
// does (of their passes with a man within a foot of the straight way 7 in 10
// went up over the top, ours half): takes it up over his head and throws it
// over him. As long as he has it in his hands for that, and it gets up over
// all of them in the time it has - let go a little sooner for it, or thrown
// a little harder, no more than OVER_QUICK of its time in the air less.
const OVER_QUICK = 0.8;
// (And a man reckoned this much farther off than that is one, too - ft: the
// ball as it is let go, still coming off his hand, goes by that much nearer
// than its line here, in 4 whole games.)
const AS_FLOWN = 0.3;
const OVER_LOOKS = 12;
const BODY = bodyOf();
const UNDER = BODY.shoulderW + BODY.upperR + BALL_R;
const overThem = (
	tl: CourtTimeline,
	men: readonly Track[],
	passer: Track,
	catcher: Track,
	act: Act,
	i: number,
	was: number,
	t1: number,
	at: Pt,
): boolean => {
	const seg = tl.ball[i]!;
	const held = tl.ball[i - 1]!;
	if (seg.kind !== "fly" || held.kind !== "hold" || held.style !== "hold") {
		return false;
	}
	const heights = (tr: Track) =>
		overheadHeights(bodyOf(tl.gaits?.get(tr.pid)?.inches));
	const start = passer.acts.reduce(
		(m, a) => (a !== act && a.t0 < act.t0 && a.t1 > m ? a.t1 : m),
		held.t0,
	);
	const soonest = start + LOB_WIND;
	const let0 = heights(passer).let;
	const caught = heights(catcher).caught;
	// (How long it has to be in the air, let go at t.)
	const airFrom = (t: number): number => {
		floorSpotTo(passer, t, at);
		const ax = at.x;
		const ay = at.y;
		floorSpotTo(catcher, t1, at);
		const dx = at.x - ax;
		const dy = at.y - ay;
		let need = PASS_AIR_LEAST;
		for (let k = 1; k < OVER_LOOKS; k++) {
			const u = k / OVER_LOOKS;
			const x = ax + dx * u;
			const y = ay + dy * u;
			const now = t + (t1 - t) * u;
			floorSpotTo(passer, now, at);
			if (Math.hypot(at.x - x, at.y - y) < OVER_ENDS) {
				continue;
			}
			floorSpotTo(catcher, now, at);
			if (Math.hypot(at.x - x, at.y - y) < OVER_ENDS) {
				continue;
			}
			for (const tr of men) {
				if (
					tr.team !== passer.team &&
					floorSpotTo(tr, now, at) &&
					Math.hypot(at.x - x, at.y - y) < UNDER
				) {
					need = Math.max(
						need,
						overAirFor(
							heights(tr).crown +
								BALL_R +
								OVER_ROOM -
								(let0 + (caught - let0) * u),
							u,
						),
					);
				}
			}
		}
		return need;
	};
	// (Looked at again from when that has it let go: the men have moved.)
	let t0 = Math.max(was, soonest);
	for (let k = 0; k < 2; k++) {
		t0 = Math.min(t0, t1 - airFrom(t0));
	}
	if (
		t0 < soonest ||
		t1 - t0 < (t1 - was) * OVER_QUICK ||
		t1 - t0 < airFrom(t0) - 1
	) {
		return false;
	}
	act.anim = "passOverhead";
	act.t0 = t0 - LOB_WIND;
	act.t1 = t0 + (LOB_WIND * (1 - OVERHEAD_LET)) / OVERHEAD_LET;
	delete act.mirror;
	delete act.clock;
	passer.acts.sort((a, b) => a.t0 - b.t0);
	seg.t0 = t0;
	seg.t1 = t1;
	seg.to = { pid: catcher.pid };
	if (tl.ball[i + 1]?.kind === "fly") {
		// (Not off the floor now.)
		tl.ball.splice(i + 1, 1);
	}
	const taking = catcher.acts.find((a) => a.t0 <= t1 && a.t1 > t1);
	if (taking?.anim === "catch") {
		taking.catchAt = "high";
		delete taking.mirror;
	}
	return true;
};

// A quick flick's clock, no load to it (see loaded).
export const quickPass = (): NonNullable<Act["clock"]> => [
	[0, PASS_LOADED],
	[LET, LET],
	[1, 1],
];

// His act's clock, the ball let go at t0: all of the load where there is
// time for it, straight out from it where there is none.
const loaded = (act: Act, t0: number): void => {
	const wind = t0 - act.t0;
	const late = Math.min(
		1,
		Math.max(0, (TAKE_OUT - wind) / (TAKE_OUT - LOAD_LEAST)),
	);
	act.clock = [
		[0, PASS_LOADED * late],
		[wind / (act.t1 - act.t0), LET],
		[1, 1],
	];
};

const fromTo = { x: 0, y: 0, dx: 0, dy: 0 };
const pick = (
	tl: CourtTimeline,
	men: readonly Track[],
	passer: Track,
	catcher: Track,
	act: Act,
	i: number,
	t0: number,
	t1: number,
	at: Pt,
	level: Level | undefined,
): void => {
	if (!floorSpotTo(passer, t0, at)) {
		return;
	}
	const ax = at.x;
	const ay = at.y;
	if (!floorSpotTo(catcher, t1, at)) {
		return;
	}
	const mx = at.x;
	const my = at.y;
	// (Out to a side of him only where he just takes it: not up high, off the
	// floor or into a finish.)
	const taking = catcher.acts.find((a) => a.t0 <= t1 && a.t1 > t1);
	const plain =
		taking?.anim === "catch" &&
		taking.catchAt === undefined &&
		taking.mirror === undefined;
	// Everybody of theirs near its way, at each look: where, and how far
	// through its flight - and where the two of them are then.
	const theirs: number[] = [];
	let inFirst = false;
	let inLast = false;
	const ends: number[] = [];
	const wx = mx - ax;
	const wy = my - ay;
	const w2 = Math.max(1e-6, wx * wx + wy * wy);
	const looks = Math.max(8, Math.ceil(Math.sqrt(w2) / LOOK));
	for (let k = 0; k <= looks; k++) {
		const u = k / looks;
		const t = t0 + (t1 - t0) * u;
		floorSpotTo(passer, t, at);
		const px = at.x;
		const py = at.y;
		floorSpotTo(catcher, t, at);
		ends.push(px, py, at.x, at.y);
		// (The ball then, straight from the one to the other - out of both
		// men's reach.)
		const qx = ax + wx * u;
		const qy = ay + wy * u;
		const out =
			Math.hypot(qx - px, qy - py) >= OVER_ENDS &&
			Math.hypot(qx - at.x, qy - at.y) >= OVER_ENDS;
		for (const tr of men) {
			if (tr.team === passer.team || !floorSpotTo(tr, t, at)) {
				continue;
			}
			const v = Math.min(
				1,
				Math.max(0, ((at.x - ax) * wx + (at.y - ay) * wy) / w2),
			);
			if (
				Math.hypot(at.x - ax - wx * v, at.y - ay - wy * v) <
				AROUND_ROOM + REACH_MOST
			) {
				if (out && Math.hypot(at.x - qx, at.y - qy) < AROUND_ROOM) {
					inFirst ||= u < IN_HALF;
					inLast ||= u > 1 - IN_HALF;
				}
				theirs.push(k, at.x, at.y);
			}
		}
	}
	// (How far round each of them is by then - come round slowly, he is not
	// where he means to be: all of his turning worked through, so only where
	// there is somebody by it on his end of its way.)
	const to = inLast
		? whileStill(() => facingAt(tl, catcher.pid, t1))
		: yawTarget(tl, catcher, t1);
	const cto = Math.cos(to);
	const sto = Math.sin(to);
	const held = tl.ball[i - 1]!;
	const before = tl.ball[i - 2];
	const hand =
		held.kind === "hold" &&
		held.style === "hold" &&
		t0 - held.t0 < PICKED &&
		before?.kind === "hold" &&
		before.pid === passer.pid &&
		before.style === "dribble"
			? (before.hand ?? "R")
			: undefined;
	const seg = tl.ball[i]!;
	const bounce = seg.kind === "fly" && !("pid" in seg.to);
	const now = letSide(act);
	// (From where he lets it go to where it is caught: into fromTo.)
	let cy = 1;
	let sy = 0;
	const lineOf = (
		l: Pick<Let, "f" | "s">,
		mirror: boolean,
		out: -1 | 0 | 1,
	): void => {
		const s = mirror ? -l.s : l.s;
		const c = out === 0 ? TAKEN : TAKEN_SIDE;
		fromTo.x = ax + cy * l.f - sy * s;
		fromTo.y = ay + sy * l.f + cy * s;
		fromTo.dx = mx + cto * c.f - sto * c.s * out - fromTo.x;
		fromTo.dy = my + sto * c.f + cto * c.s * out - fromTo.y;
	};
	// (How near a man of theirs it comes, on that line.)
	const nearOf = (): number => {
		const { x, y, dx, dy } = fromTo;
		let near = Infinity;
		for (let j = 0; j < theirs.length; j += 3) {
			const k = theirs[j]!;
			const px = x + (dx * k) / looks;
			const py = y + (dy * k) / looks;
			if (
				Math.hypot(px - ends[k * 4]!, py - ends[k * 4 + 1]!) < OVER_ENDS ||
				Math.hypot(px - ends[k * 4 + 2]!, py - ends[k * 4 + 3]!) < OVER_ENDS
			) {
				continue;
			}
			near = Math.min(
				near,
				Math.hypot(px - theirs[j + 1]!, py - theirs[j + 2]!),
			);
		}
		return near;
	};
	const score = (l: Let, mirror: boolean, out: -1 | 0 | 1): number => {
		const s = mirror ? -l.s : l.s;
		const c = out === 0 ? TAKEN : TAKEN_SIDE;
		lineOf(l, mirror, out);
		const near = nearOf();
		const { x, y, dx, dy } = fromTo;
		// (How far round from where the ball is in front of him he throws it.)
		const turn = Math.abs(
			Math.atan2((x - ax) * dy - (y - ay) * dx, (x - ax) * dx + (y - ay) * dy),
		);
		return (
			Math.min(near, AROUND_ROOM) -
			l.reach -
			c.reach -
			Math.max(0, turn - ACROSS_FROM) * ACROSS -
			(hand !== undefined && l.s > 0 && (hand === "L") !== mirror
				? OTHER_HAND
				: 0) +
			(s === now ? AS_IS : 0)
		);
	};
	const reaches = plain ? TAKEN_AT : TAKEN_AT.slice(0, 1);
	const takes = (out: -1 | 0 | 1): void => {
		if (out !== 0) {
			taking!.catchAt = "side";
			if (out < 0) {
				taking!.mirror = true;
			}
		}
	};
	// Thrown with some flair, if he would and it gets there.
	if (
		level &&
		throwsItShowy(
			{
				tl,
				men,
				passer,
				catcher,
				act,
				i: i - 1,
				held,
				came: before,
				t0,
				ax,
				ay,
				mx,
				my,
				bounce,
				over: act.anim === "passOverhead",
				hand,
				level,
			},
			(f, s, yaw) => {
				cy = Math.cos(yaw);
				sy = Math.sin(yaw);
				let near = -Infinity;
				let out_: -1 | 0 | 1 = 0;
				for (const out of reaches) {
					lineOf({ f, s }, false, out);
					const n = nearOf() - (out === 0 ? 0 : TAKEN_SIDE.reach);
					if (n > near) {
						near = n;
						out_ = out;
					}
				}
				if (near < AROUND_LEAST + AS_FLOWN) {
					return false;
				}
				takes(out_);
				return true;
			},
		)
	) {
		return;
	}
	if (act.anim === "passOverhead") {
		return;
	}
	const yaw = inFirst
		? whileStill(() => facingAt(tl, passer.pid, t0))
		: yawTarget(tl, passer, t0);
	cy = Math.cos(yaw);
	sy = Math.sin(yaw);
	let best = -Infinity;
	let let_ = LETS[0]!;
	let left = false;
	let taken: -1 | 0 | 1 = 0;
	for (const out of reaches) {
		for (const l of LETS) {
			for (const mirror of l.s > 0 ? [false, true] : [false]) {
				const v = score(l, mirror, out);
				if (v > best) {
					best = v;
					let_ = l;
					left = mirror;
					taken = out;
				}
			}
		}
	}
	// (No way round them: up over them, if he can get it up there.)
	const len = Math.hypot(mx - ax, my - ay);
	lineOf(let_, left, taken);
	if (
		len >= OVER_LEAST &&
		nearOf() < AROUND_LEAST + AS_FLOWN &&
		overThem(tl, men, passer, catcher, act, i, t0, t1, at)
	) {
		return;
	}
	takes(taken);
	if ((left ? -let_.s : let_.s) !== now) {
		act.anim = bounce ? let_.bounce : let_.straight;
		if (left) {
			act.mirror = true;
		} else {
			delete act.mirror;
		}
	}
	loaded(act, t0);
};
