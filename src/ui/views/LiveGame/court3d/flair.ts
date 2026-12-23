import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import {
	facingAt,
	floorSpotTo,
	forgetTurns,
	whileStill,
	yawTarget,
} from "./evaluate.ts";
import { COURT_H, type Pt, rimX } from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

// THE PASSES THAT GET A CROWD UP. Behind his back off the dribble to a man
// on his other side; wrapped round the big man who has stepped up to him
// under the basket; dropped off or kicked out from up in the air, going up as
// if to lay it in; slung out to the arc in the one hand on the drive; thrown
// off to the side with his chest and his eyes somewhere else; touched
// straight on.
//
// Nobody is down to throw one: each is a pass of the game's, at its moment,
// to the man it goes to, thrown as the man with it would be tempted to throw
// it just there - by how he is going and turned before he squares up to it,
// which hand has the ball, where his man is and where the other one is round
// him. How often he gives in to it is by his passing (and his handle, off the
// dribble). And it goes only where it gets there: as clear of the men in its
// way, from the hand it leaves, as any other (see passHands.ts, which
// asks for it, and throws it the plain way where this does not).

type Kind = "wrap" | "dump" | "behind" | "whip" | "noLook" | "touch";
type Throw = {
	anim: AnimName;
	// (Put down on the floor to him: another picture, if it is.)
	bounce?: AnimName;
	// Where the ball is as it goes (his own frame, ft: out in front of his
	// middle, and to his right - see poses.ts).
	f: number;
	s: number;
	// As long as it takes him, at the least and with time for it (ms).
	least: number;
	most: number;
	// How far round to the side of the hand with it the other man is, from
	// and to (radians; less than nothing: across him, to his other side).
	from: number;
	to: number;
	// How often the finest passer there is gives in to it, and one with none.
	fine: number;
	poor: number;
	// (By his handle as well.)
	handle?: true;
};
const DEG = Math.PI / 180;
export const THROWS: Record<Kind, Throw> = {
	wrap: {
		anim: "passWrap",
		bounce: "passBounceWrap",
		f: 2.4,
		s: 2.3,
		least: 210,
		most: 380,
		from: 0,
		to: 100 * DEG,
		fine: 1,
		poor: 0.25,
	},
	dump: {
		anim: "passDump",
		f: 2.5,
		s: 1.7,
		least: 240,
		most: 440,
		from: -35 * DEG,
		to: 115 * DEG,
		fine: 1,
		poor: 0.5,
	},
	behind: {
		anim: "passBehind",
		f: -0.4,
		s: -1.4,
		least: 190,
		most: 330,
		from: -150 * DEG,
		to: -55 * DEG,
		fine: 0.85,
		poor: 0.01,
		handle: true,
	},
	whip: {
		anim: "passWhip",
		f: 3,
		s: 0.1,
		least: 220,
		most: 400,
		from: -130 * DEG,
		to: 35 * DEG,
		fine: 1,
		poor: 0.25,
	},
	noLook: {
		anim: "passNoLook",
		f: 1.4,
		s: 2.55,
		least: 150,
		most: 260,
		from: 35 * DEG,
		to: 105 * DEG,
		fine: 0.4,
		poor: 0.005,
	},
	touch: {
		anim: "passTouch",
		f: 2.3,
		s: 0,
		least: 110,
		most: 380,
		from: -65 * DEG,
		to: 65 * DEG,
		fine: 1,
		poor: 0.5,
	},
};
const KINDS = Object.keys(THROWS) as Kind[];
// (How far out to his side the ball is as each goes: see passHands.ts.)
export const FLAIR_SIDES = KINDS.flatMap((k): [AnimName, number][] => {
	const { anim, bounce, s } = THROWS[k];
	return bounce
		? [
				[anim, s],
				[bounce, s],
			]
		: [[anim, s]];
});

// Never brought in to him: gone again this soon after it came (ms).
const TOUCHED = 380;
const TOUCH = 20;
// The way he faces before he comes round to throw it: this long before it
// goes (ms).
const BEFORE = 350;
// Going the way his chest goes from this fast (ft a second).
const GOING = 5;
// (Turned once he does it, he may be this much further round off it.)
const SLACK = 12 * DEG;
// The way he carries on: at something this far on (ft).
const ON = 16;
// (How long he follows it through, where nothing else has him, ms.)
const THROUGH = 380;
// Up with it off one foot, before he lets it go and till he is down again
// (ms) - as high as that long in the air has him - and on his feet a moment
// before anything else.
const UP_FOR = 190;
const DOWN_IN = 240;
const LAND = 130;
const PEAK =
	(32.2 * ((UP_FOR + DOWN_IN) / 1000) * ((UP_FOR + DOWN_IN) / 1000)) / 8;
// (Nothing to push off up there: straight on, no more than this off it, ft.)
const BENDS = 0.4;
const BEAT = 350;
const LET = 0.4;
const LOADED = 0.3;

export type Level = (pid: number, keys: RatingKey[]) => number | undefined;

export type Asked = {
	tl: CourtTimeline;
	men: readonly Track[];
	passer: Track;
	catcher: Track;
	act: Act;
	// The ball in his hands (which piece of it), and what it was before that.
	i: number;
	held: BallSeg;
	came: BallSeg | undefined;
	t0: number;
	// Where he is as it goes, and the other man as he takes it.
	ax: number;
	ay: number;
	mx: number;
	my: number;
	bounce: boolean;
	// (Up over them, as it is: longer in the air than one straight to him.)
	over: boolean;
	// The hand he was dribbling with, just before.
	hand: "L" | "R" | undefined;
	level: Level;
};

const wrapPi = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));
const at: Pt = { x: 0, y: 0 };

// Which of them it might be, by where they are: before the way he is turned
// is looked at, which takes some working out.
const fits = (
	kind: Kind,
	q: Asked,
	len: number,
	pace: number,
	own: number,
	rim: number,
	toRim: number,
): boolean => {
	const had = q.t0 - q.held.t0;
	if (q.over && kind !== "dump" && kind !== "whip") {
		return false;
	}
	switch (kind) {
		case "wrap":
			return rim < 13 && own < 5 && pace < 13 && len > 4 && len < 18;
		case "dump":
			return (
				rim > 3 && rim < 13 && own < 7 && toRim > 0.2 && pace > 6 && len < 32
			);
		case "behind":
			return (
				q.hand !== undefined && pace > 4 && own < 10 && len > 5 && len < 26
			);
		case "whip":
			return (
				!q.bounce &&
				rim < 19 &&
				pace > 6 &&
				len > 14 &&
				len < 42 &&
				Math.hypot(rimX(q.passer.team) - q.mx, COURT_H / 2 - q.my) > 18
			);
		case "noLook":
			return len > 5 && len < 27 && own < 12;
		case "touch":
			return (
				!q.bounce &&
				had < TOUCHED &&
				q.came?.kind === "fly" &&
				!q.came.dead &&
				len > 6 &&
				len < 32
			);
	}
};

// Straight on at one speed while he is up?
const straightOn = (tr: Track, t0: number, t1: number): boolean => {
	if (!floorSpotTo(tr, t0, at)) {
		return false;
	}
	const { x, y } = at;
	floorSpotTo(tr, t1, at);
	const ex = at.x;
	const ey = at.y;
	for (const u of [0.25, 0.5, 0.75]) {
		floorSpotTo(tr, t0 + (t1 - t0) * u, at);
		if (Math.hypot(at.x - x - (ex - x) * u, at.y - y - (ey - y) * u) > BENDS) {
			return false;
		}
	}
	return true;
};

// A man of theirs right there in front of him, to go round.
const FACED = 5;
const inFront = (q: Asked, yaw: number): boolean =>
	q.men.some((tr) => {
		if (tr.team === q.passer.team || !floorSpotTo(tr, q.t0, at)) {
			return false;
		}
		const x = at.x - q.ax;
		const y = at.y - q.ay;
		return (
			Math.hypot(x, y) < FACED &&
			Math.abs(wrapPi(Math.atan2(y, x) - yaw)) < 55 * DEG
		);
	});

// Somebody else to look at, or the rim: whatever is nearest the way he faces.
const lookedAt = (q: Asked, yaw: number): Pt => {
	let best = { x: rimX(q.passer.team), y: COURT_H / 2 };
	let off =
		Math.abs(wrapPi(Math.atan2(best.y - q.ay, best.x - q.ax) - yaw)) + 0.15;
	for (const tr of q.men) {
		if (
			tr === q.passer ||
			tr === q.catcher ||
			tr.team !== q.passer.team ||
			!floorSpotTo(tr, q.t0, at)
		) {
			continue;
		}
		const d = Math.abs(wrapPi(Math.atan2(at.y - q.ay, at.x - q.ax) - yaw));
		if (d < off) {
			off = d;
			best = { x: at.x, y: at.y };
		}
	}
	return off < 50 * DEG
		? best
		: { x: q.ax + Math.cos(yaw) * ON, y: q.ay + Math.sin(yaw) * ON };
};

// The pass, thrown that way: `clear` says whether it gets there, let go from
// there as he is turned then (out in front of him and to his right, ft; the
// way he faces). Whether he threw one.
export const throwsItShowy = (
	q: Asked,
	clear: (f: number, s: number, yaw: number) => boolean,
): boolean => {
	const { tl, passer, act, i: at_, held, came, t0, ax, ay } = q;
	const pss = q.level(passer.pid, ["pss"]);
	if (
		pss === undefined ||
		held.kind !== "hold" ||
		held.style !== "hold" ||
		!floorSpotTo(passer, t0 - 200, at)
	) {
		return false;
	}
	const vx = (ax - at.x) / 0.2;
	const vy = (ay - at.y) / 0.2;
	const pace = Math.hypot(vx, vy);
	const dir = Math.atan2(q.my - ay, q.mx - ax);
	const len = Math.hypot(q.mx - ax, q.my - ay);
	const hx = rimX(passer.team) - ax;
	const hy = COURT_H / 2 - ay;
	const rim = Math.hypot(hx, hy);
	const toRim = (vx * hx + vy * hy) / Math.max(1e-6, pace * rim);
	let own = Infinity;
	for (const tr of q.men) {
		if (tr.team !== passer.team && floorSpotTo(tr, t0, at)) {
			own = Math.min(own, Math.hypot(at.x - ax, at.y - ay));
		}
	}
	// From when he has it in his hands for it, nothing else of his in the way
	// - and till what he does next.
	let start = -Infinity;
	let next = Infinity;
	// (Still taking it.)
	let took: Act | undefined;
	for (const a of passer.acts) {
		if (a === act) {
			continue;
		}
		if (a.anim === "catch" && a.t0 < held.t0 && a.t1 > held.t0) {
			took = a;
		} else if (a.t0 < act.t0) {
			start = Math.max(start, a.t1);
		} else if (a.t0 > t0) {
			next = Math.min(next, a.t0);
		}
	}
	const touches = Math.max(start, held.t0 + TOUCH);
	start = Math.max(start, took?.t1 ?? 0);
	// (Off his dribble he picks it up as soon as he needs to for it: a beat
	// into the last of it, at the soonest.)
	const soonest = Math.max(
		start,
		q.hand !== undefined && came && !(came.kind === "hold" && came.move)
			? Math.min(held.t0, came.t0 + BEAT)
			: held.t0,
	);
	start = Math.max(start, held.t0);
	let yaw0: number | undefined;
	for (const [i, kind] of KINDS.entries()) {
		const how = THROWS[kind];
		if (
			t0 - (kind === "touch" ? touches : soonest) < how.least ||
			!fits(kind, q, len, pace, own, rim, toRim) ||
			(kind === "dump" &&
				(next < t0 + DOWN_IN + LAND ||
					!straightOn(passer, t0 - UP_FOR, t0 + DOWN_IN)))
		) {
			continue;
		}
		const drb = how.handle ? (q.level(passer.pid, ["drb"]) ?? pss) : pss;
		const good = Math.min(1, Math.max(0, (pss * 2 + drb) / 3));
		if (
			hash01(passer.pid * 16 + i, Math.round(t0)) >=
			how.poor + (how.fine - how.poor) * good * good
		) {
			continue;
		}
		// (On the go his chest goes the way he does.)
		yaw0 ??=
			pace > GOING ? Math.atan2(vy, vx) : yawTarget(tl, passer, t0 - BEFORE);
		const round = wrapPi(dir - yaw0);
		const left =
			how.s <= 0 || kind === "whip"
				? q.hand === undefined
					? kind === "whip" && round > 0
					: q.hand === "L"
				: round < 0;
		if (kind === "wrap" && !inFront(q, yaw0)) {
			continue;
		}
		if (
			kind === "noLook" &&
			q.hand !== undefined &&
			(q.hand === "L") !== left
		) {
			continue;
		}
		const side = left ? -round : round;
		if (side < how.from || side > how.to) {
			continue;
		}
		const was = { ...act };
		// (Touched on, the taking of it is over as soon as it is in his hands.)
		const tookTo = took?.t1;
		if (took && kind === "touch") {
			took.t1 = Math.min(took.t1, held.t0 + TOUCH);
		}
		act.anim = q.bounce && how.bounce ? how.bounce : how.anim;
		if (left && how.s !== 0) {
			act.mirror = true;
		} else {
			delete act.mirror;
		}
		act.t0 = Math.max(
			kind === "touch" ? touches : Math.min(start, soonest),
			t0 - how.most,
		);
		if (act.t0 < held.t0) {
			tl.ball[at_] = { ...held, t0: act.t0 };
		}
		act.t1 = Math.max(act.t1, Math.min(next, t0 + THROUGH));
		if (kind !== "touch" && kind !== "whip") {
			// (He goes on as he was, and looks it: not round at the man he
			// throws it to.)
			act.look = { x: ax + Math.cos(yaw0) * ON, y: ay + Math.sin(yaw0) * ON };
			act.eyes = lookedAt(q, yaw0);
		}
		const ms = act.t1 - act.t0;
		act.clock = [
			// (Out there with it already, and less time for it.)
			[0, LOADED * Math.max(0, 1 - (t0 - act.t0) / (0.8 * how.most))],
			[(t0 - act.t0) / ms, LET],
			[1, 1],
		];
		if (kind === "dump") {
			act.jump = [
				(t0 - UP_FOR - act.t0) / ms,
				(t0 + DOWN_IN - act.t0) / ms,
				PEAK,
			];
		}
		forgetTurns([passer]);
		// (Turned as he really is as it goes: still there, that far round him,
		// and the way to him open from there?)
		// (Going on as he was, that is the way he means to face; coming round to
		// it, how far he has got - all of his turning worked through.)
		const yaw =
			act.eyes === undefined
				? whileStill(() => facingAt(tl, passer.pid, t0))
				: yawTarget(tl, passer, t0);
		const now = wrapPi(dir - yaw) * (left ? -1 : 1);
		if (
			now > how.from - SLACK &&
			now < how.to + SLACK &&
			clear(how.f, left ? -how.s : how.s, yaw)
		) {
			return true;
		}
		for (const k of Object.keys(act) as (keyof Act)[]) {
			delete act[k];
		}
		Object.assign(act, was);
		tl.ball[at_] = held;
		if (took) {
			took.t1 = tookTo!;
		}
		forgetTurns([passer]);
	}
	return false;
};
