import type { CourtTimeline, Track } from "../court3d/director.ts";
import {
	bodyPoint,
	movedOnto,
	movedSelf,
	type PlayerState,
} from "../court3d/evaluate.ts";
import { LEG } from "../court3d/mover/body.ts";
import { loadMover } from "../court3d/mover/load.ts";
import { type Game, moverAhead, selfAt } from "../court3d/mover/men.ts";
import type { Floor } from "../court3d/mover/mover.ts";
import { carriedOn, trunkOf } from "../court3d/moves/retarget.ts";
import {
	type Body,
	type HandOn,
	type Limb,
	type Posed,
	skeleton,
	type V3,
	v3,
} from "../court3d/poses.ts";
import { hash01 } from "../court3d/hash01.ts";
import type { BallHold, BallSeg, Leg, Part, Play } from "./director.ts";
import { facesIn, flightOf, type HandsOf, manAt, spotIn } from "./evaluate.ts";
import type { Role } from "./formations.ts";
import type { Pt, Pt3 } from "./geometry.ts";
import { gridironBall, gridironState } from "./gridiron.ts";
import { ballOnItsOwn, OWN } from "./nflFacing.ts";
import {
	downAt,
	type Fall,
	fallIn,
	fallOff,
	fallsOf,
	floorAt,
	WALKS_MS,
} from "./nflFalls.ts";
import {
	lets,
	stepUp,
	throwAt,
	throwIn,
	throwsOf,
	turnedIn,
} from "./nflThrows.ts";
import { armsOf, type Move } from "./poses.ts";
import { BALL_R } from "./sculpt.ts";
import type { FieldPlayerState } from "./sprite.ts";

// FOOTBALL'S MEN MOVING BY THEMSELVES, as basketball's do (court3d/mover): a
// play is told to the same engine as a stretch of a game is - who is on the
// field, when each of them has nothing of the play's own to do with his body
// but get where he is going, where that is, which way he faces on the way (see
// nflFacing.ts), and the ball. How he runs, backs off, slides, cuts and stops is
// a small network's (public/img/moves/moverFootball.bin): the same as
// basketball's in every way but what it was taught on, real men's ways through
// NFL plays.

export const loadNflMover = () => loadMover("/img/moves/moverFootball.bin?v=4");

// Who does: everybody who plays on it, a return man and those after him too, but
// the men who kick it and the one who holds it for them.
const KICKS = new Set<Role>(["K", "P", "H"]);
type Man = Track & { part: Part; play: Play };
type Told = CourtTimeline & {
	play: Play;
	bodies: ReadonlyMap<number, Body>;
	// Each man as he was made last, and as he was when he was last the play's.
	selves: Map<number, { t: number; is: ReturnType<typeof selfAt> }>;
	asWas: Map<number, AsWas>;
};
export type Bodies = ReadonlyMap<number, Body>;

// UP AGAINST A MAN, blocking him or being blocked: his feet, his legs and his
// back are his own as ever, down low, wide and into him; his hands are on the man
// (see gridironContact.ts).
const BLOCKS: ReadonlySet<Move> = new Set<Move>(["engage", "passSet", "drive"]);
// THE BALL IN HIS HANDS, the arm he has it in - or both - is the play's, on his
// own shoulders: tucked away, or up at his chest to throw it.
const HELD: Partial<Record<BallHold, readonly [R: boolean, L: boolean]>> = {
	carry: [true, false],
	carryL: [false, true],
	cover: [true, true],
	coverL: [true, true],
	hands: [true, true],
};
// OUT FOR THE BALL: his whole body goes, told where his hands are to be and at
// what moment (see reachesOf). Up off the ground for it too.
const REACHES: ReadonlySet<Move> = new Set<Move>([
	"catch",
	"leapCatch",
	"reachUp",
	"leap",
]);
// What he does with his feet under him, and nothing else: cutting off his way,
// going round, handing it off. (What his arms have to do in it is the play's, see
// armsBy.)
const ON_HIS_FEET: ReadonlySet<Move> = new Set<Move>([
	...OWN,
	"stand",
	"juke",
	"spin",
	"catch",
	"leapCatch",
	"leap",
	"handOff",
]);
// All a leg of his has him do is go, or that.
const isHis = (play: Play, part: Part, l: Leg): boolean =>
	fallIn(play, part, l) !== undefined ||
	throwIn(play, part, l) ||
	((BLOCKS.has(l.move) ? !l.ball && !l.arms : ON_HIS_FEET.has(l.move)) &&
		!l.on &&
		(l.ball ? HELD[l.ball] !== undefined : true) &&
		(l.move !== "leap" || reachIn(play, part, l) !== undefined));
// (Something else for less than this in the middle of it, on through it, ms.)
const THROUGH_MS = 200;
// (The last so much of what is his own he is where the play has him again, ms.)
const ENDS_MS = 600;
export const hisOwn = (play: Play, part: Part): [number, number][] => {
	const out: [number, number][] = [];
	// (Down with a man, or by one: on past the whistle, till he is up and has walked
	// it off.)
	const down = fallsOf(play, part).at(-1);
	const end = down
		? Math.max(
				play.whistle,
				down.up ? down.up[1] + WALKS_MS + ENDS_MS : part.legs[down.legs[1]]!.t1,
			)
		: play.whistle;
	for (const l of part.legs) {
		const a = Math.max(l.t0, play.snap);
		const b = Math.min(l.t1, end);
		if (b <= a || !isHis(play, part, l)) {
			continue;
		}
		const last = out.at(-1);
		if (last && a - last[1] < THROUGH_MS) {
			last[1] = b;
		} else {
			out.push([a, b]);
		}
	}
	return out;
};
const backs = new WeakMap<Fall, number>();
const backBy = (play: Play, part: Part, f: Fall): number => {
	let at = backs.get(f);
	if (at === undefined) {
		const his = hisOwn(play, part).find(([a, b]) => a <= f.t0 && b > f.t0);
		at = (his?.[1] ?? f.t1) - ENDS_MS;
		if (f.up) {
			at = Math.min(at, f.up[1] + WALKS_MS);
		}
		backs.set(f, at);
	}
	return at;
};
const manOf = (play: Play, part: Part): Man => {
	// (All he does else: from one time of his own to the next.)
	const acts: { t0: number; t1: number }[] = [];
	let from = -Infinity;
	for (const [a, b] of hisOwn(play, part)) {
		acts.push({ t0: from, t1: a });
		from = b;
	}
	acts.push({ t0: from, t1: Infinity });
	return {
		pid: part.pid,
		team: part.team,
		acts,
		shown: [[play.t0, true]],
		part,
		play,
	} as unknown as Man;
};
// How much of the time round `t` a leg of his is one of those (0 to 1): from none
// of it to all of it and back over so long (ms), a little at a time.
const EASE_MS = 300;
const muchOf = (
	part: Part,
	t: number,
	is: (l: Leg, k: number) => boolean,
	over = EASE_MS,
): number => {
	let on = 0;
	const a = t - over / 2;
	const b = t + over / 2;
	const { legs } = part;
	for (let k = 0; k < legs.length; k++) {
		const l = legs[k]!;
		if (l.t0 >= b) {
			break;
		}
		if (l.t1 > a && is(l, k)) {
			on += Math.min(b, l.t1) - Math.max(a, l.t0);
		}
	}
	const u = Math.min(1, on / over);
	return u * u * (3 - 2 * u);
};
const blocks = (l: Leg): boolean => BLOCKS.has(l.move) && l.on === undefined;
// WHERE A MAN IS, in the league's tracking and so in the play, is where his
// shoulder pads are. Leant into another man his hips are that far behind them
// (feet): the two of them have room to lean there.
const HIPS_BACK = 0.85;
const BACK_MS = 500;
// (And which way he faces.)
const yawOf = (play: Play, part: Part, t: number): number =>
	turnedIn(play, part, t, facesIn(play, part, t));
const spotOf = (play: Play, part: Part, t: number): Pt => {
	let at = spotIn(play, part, t);
	const off = fallOff(
		play,
		part,
		t,
		(p, q) => facesIn(play, p, q),
		(p, f) => backBy(play, p, f),
	);
	if (off) {
		at = { x: at.x + off.x, y: at.y + off.y };
	}
	const step = stepUp(play, part, t, (q) => spotIn(play, part, q));
	if (step) {
		at = { x: at.x + step.x, y: at.y + step.y };
	}
	const w = muchOf(part, t, blocks, BACK_MS);
	if (w === 0) {
		return at;
	}
	const yaw = facesIn(play, part, t);
	return {
		x: at.x - Math.cos(yaw) * HIPS_BACK * w,
		y: at.y - Math.sin(yaw) * HIPS_BACK * w,
	};
};
// WHERE HIS HANDS ARE TO BE, AND WHEN. A ball that comes to him: at it, both of
// them, where it is as it gets there. One he doesn't get to - over his head, or
// thrown to the man he is on - as near it as it comes.
type Hands = {
	t: number;
	// (While he is at it, ms.)
	from: number;
	till: number;
	// Where the middle of his wrists is to be: the ball's, if it is his, in front of
	// that and over it.
	wrists: Pt3;
	ball?: Pt3;
	both: boolean;
	left: boolean;
	// (See hopOf.)
	hop?: number;
};
// A ball in both his hands is so far off the middle of his wrists, the way he
// faces and up (see poses.ts heldBall).
const IN_HANDS = { f: BALL_R * 0.5 + 0.227, u: BALL_R * 0.3 + 0.196 };
// How far off his hips he takes it, and how high (feet, a man of 6 ft 1 - most of
// them between his belt and his eyes, one in ten over his helmet, a few at his
// knees), and how far off the line of it. (Up off the ground for it: as high as it
// is thrown.)
const TAKES_OUT = [1.15, 0.6] as const;
const TAKES_UP = [2.6, 4.1, 4.7, 5.2, 6, 7.4] as const;
const TAKES_ASIDE = 0.9;
// On the run (ft/s, all of it) he takes it out ahead of him, the way he goes: as
// much more so the less it comes from there.
const TAKES_RUN = 16;
// (A hand no further out than this, nor higher, for one he doesn't get.)
const REACH_OUT = 2.1;
const REACH_NEAR = 5;
const REACH_TOP = 8.3;
const REACH_LOW = 3;
const HIGH_FROM = 7.6;
const reachesBy = new WeakMap<Part, Hands[]>();
const isReach = (l: Leg): boolean =>
	REACHES.has(l.move) || (l.arms !== undefined && REACHES.has(l.arms));
const spreadBy = (all: readonly number[], u: number): number => {
	const x = Math.min(0.999, Math.max(0, u)) * (all.length - 1);
	const k = Math.floor(x);
	return all[k]! + (all[k + 1]! - all[k]!) * (x - k);
};
type Fly = Extract<BallSeg, { kind: "fly" }>;
const takenAt = (play: Play, part: Part, fly: Fly, n: number): Pt3 => {
	const t = fly.t1;
	const me = spotIn(play, part, t);
	const [a, b] = [spotIn(play, part, t - 80), spotIn(play, part, t + 80)];
	const vx = (b.x - a.x) / 0.16;
	const vy = (b.y - a.y) / 0.16;
	const v = Math.hypot(vx, vy);
	const his = (k: number) => hash01(part.pid * 17 + k, n);
	const fx = fly.from.x - me.x;
	const fy = fly.from.y - me.y;
	const far = Math.max(1, Math.hypot(fx, fy));
	const run = Math.min(1, v / TAKES_RUN) / Math.max(v, 1);
	let x = fx / far + vx * run * 1.4;
	let y = fy / far + vy * run * 1.4;
	const l = Math.max(0.3, Math.hypot(x, y));
	x /= l;
	y /= l;
	const up = fly.to.z >= HIGH_FROM;
	const out = (TAKES_OUT[0] + TAKES_OUT[1] * his(1)) * (up ? 0.6 : 1);
	const aside = TAKES_ASIDE * (his(2) - 0.5) * (up ? 0.4 : 1);
	return {
		x: me.x + x * out - y * aside,
		y: me.y + y * out + x * aside,
		z: up ? fly.to.z : spreadBy(TAKES_UP, his(3)),
	};
};
const reachesOf = (play: Play, part: Part): Hands[] => {
	const had = reachesBy.get(part);
	if (had) {
		return had;
	}
	const out: Hands[] = [];
	reachesBy.set(part, out);
	const { legs } = part;
	for (let i = 0; i < legs.length; i++) {
		if (!isReach(legs[i]!)) {
			continue;
		}
		const from = legs[i]!.t0;
		const leap = legs[i]!.move === "leap";
		while (legs[i + 1] && isReach(legs[i + 1]!)) {
			i++;
		}
		const till = legs[i]!.t1;
		if (till <= play.snap || from >= play.whistle) {
			continue;
		}
		let best: Hands | undefined;
		let near = REACH_NEAR;
		for (const [k, b] of play.ball.entries()) {
			if (b.kind !== "fly" || b.t0 > till || b.t1 < from - 1) {
				continue;
			}
			const next = play.ball[k + 1];
			if (
				next?.kind === "held" &&
				next.pid === part.pid &&
				Math.abs(next.t0 - b.t1) < 2 &&
				b.t1 <= till + 1
			) {
				const ball = takenAt(play, part, b, Math.round(b.t0));
				const yaw = facesIn(play, part, b.t1);
				best = {
					t: b.t1,
					from,
					till,
					ball,
					wrists: {
						x: ball.x - Math.cos(yaw) * IN_HANDS.f,
						y: ball.y - Math.sin(yaw) * IN_HANDS.f,
						z: ball.z - IN_HANDS.u,
					},
					both: true,
					left: false,
				};
				break;
			}
			const [a, z] = [Math.max(from + 150, b.t0), Math.min(till - 80, b.t1)];
			for (let t = a; t <= z; t += 40) {
				const at = flightOf(play, k, t).at;
				const me = spotIn(play, part, t);
				const [x, y] = [at.x - me.x, at.y - me.y];
				const d = Math.hypot(x, y);
				// (High over him it is far off, however near it goes by.)
				const off = d + Math.max(0, at.z - REACH_TOP) * 0.5;
				if (off < near && at.z > 1) {
					near = off;
					const w = Math.min(1, REACH_OUT / Math.max(d, 0.1));
					const yaw = facesIn(play, part, t);
					best = {
						t,
						from,
						till,
						wrists: {
							x: me.x + x * w,
							y: me.y + y * w,
							z: Math.min(REACH_TOP, Math.max(REACH_LOW, at.z - 0.3)),
						},
						both: !leap,
						// (Down the field y goes to his right.)
						left: y * Math.cos(yaw) - x * Math.sin(yaw) < 0,
					};
				}
			}
		}
		if (best) {
			out.push(best);
		}
	}
	return out;
};
const reachIn = (play: Play, part: Part, l: Leg): Hands | undefined =>
	reachesOf(play, part).find((h) => h.from <= l.t0 + 1 && h.till >= l.t1 - 1);

// ROUND, OR OFF ANOTHER WAY, so quick that he has to be told of it closer
// together: a spin, a cut off a planted foot, turned well round in a block.
// And as the ball gets to him: at a sprint he would else be a foot from where it
// does.
const CLOSE_TURN = 1.6;
const CLOSE_MS = [250, 350] as const;
const CLOSE_BALL = 70;
// (And in a tackle, till he is up from it.)
const CLOSE_HOLD = 200;
const CLOSE_THROW = [400, 230] as const;
const inFall = (f: Fall, t: number): boolean =>
	t > f.held[0] - CLOSE_HOLD &&
	t < Math.max(f.held[1], f.up?.[1] ?? Infinity) + CLOSE_HOLD;
const closeAt = (play: Play, part: Part, t: number): boolean =>
	fallsOf(play, part).some((f) => inFall(f, t)) ||
	throwAt(play, part, t, ...CLOSE_THROW) !== undefined ||
	reachesOf(play, part).some((h) => Math.abs(h.t - t) < CLOSE_BALL) ||
	part.legs.some(
		(l) =>
			l.t0 - CLOSE_MS[0] < t &&
			l.t1 + CLOSE_MS[1] > t &&
			(l.move === "juke" ||
				l.move === "spin" ||
				Math.abs(l.turn ?? 0) > CLOSE_TURN),
	);

// (What he is told he is about, up against a man: see tools/court3d-mover.)
const BLOCKING = 4;
const BLOCKED = 5;
const plays = new WeakMap<Play, Told>();
const toldOf = (play: Play, bodies: Bodies): Told => {
	let told = plays.get(play);
	if (!told) {
		told = {
			play,
			bodies,
			// (Not back where the play has him before it is out of sight.)
			end: play.t1 + ENDS_MS,
			selves: new Map(),
			asWas: new Map(),
			ball: play.ball.map((b) => ({
				kind: b.kind === "fly" ? "fly" : "hold",
				t0: b.t0,
			})),
			tracks: new Map(
				play.parts
					.filter((p) => !KICKS.has(p.role))
					.map((p) => [p.pid, manOf(play, p)]),
			),
		} as unknown as Told;
		plays.set(play, told);
	}
	told.bodies = bodies;
	return told;
};

const legOf = (b: Body) => b.thigh + b.shin;
// (A foot no further than this off the turf is down on it, feet.)
const DOWN = 0.12;
// (Twenty-two of them on at the snap, all at once: begun while they line up. And so
// far on that the last of a long play is begun as soon as there is time for it: all
// their next windows are wanted at one moment too, and any less far, men were not
// made in time 5 s into it.)
const LEAD_MS = 6000;
const THROWING: Floor = {
	hold: 0,
	x: 0,
	y: 0,
	down: 0,
	front: 1,
	rises: true,
};
const GAME: Game = {
	lead: LEAD_MS,
	spot: (_, tr, t) => spotOf((tr as Man).play, (tr as Man).part, t),
	yaw: (_, tr, t) => yawOf((tr as Man).play, (tr as Man).part, t),
	ball: (tl, t) => {
		const { play } = tl as Told;
		const b = play.ball.findLast((x) => x.t0 <= t) ?? play.ball[0];
		if (b?.kind !== "held") {
			return b && ballOnItsOwn(b, t);
		}
		const who = play.parts.find((p) => p.pid === b.pid);
		return who && spotIn(play, who, t);
	},
	off: () => [],
	guards: (tr) => (tr as Man).team !== (tr as Man).play.offense,
	hands: (_, tr, t) => {
		const { part, play } = tr as Man;
		return part.legs.some((l) => l.t0 <= t && l.t1 > t && blocks(l))
			? part.team === play.offense
				? BLOCKING
				: BLOCKED
			: 0;
	},
	reach: (tr, t0, t1) => {
		const { part, play } = tr as Man;
		const h = reachesOf(play, part).find((q) => q.t >= t0 && q.t < t1);
		const x = throwsOf(play, part).find((q) => q.t >= t0 && q.t < t1);
		if (x && !(h && h.t < x.t)) {
			return { t: x.t, left: x.left, ...lets(x, spotOf(play, part, x.t)) };
		}
		return (
			h && { t: h.t, left: h.left, ...(h.both && { both: true }), ...h.wrists }
		);
	},
	close: (tr, t) => closeAt((tr as Man).play, (tr as Man).part, t),
	floor: (tr, t) => {
		const { play, part } = tr as Man;
		return (
			floorAt(play, part, t, (p) => spotOf(play, p, t)) ??
			// (On his feet, at a throw: told him where, on the ground, he would be
			// told that he gets up.)
			(throwAt(play, part, t) && THROWING)
		);
	},
	him: (tl, pid, t) => {
		const { part, play } = tl.tracks.get(pid) as Man;
		const of = manAt(play, part, t);
		const b = (tl as Told).bodies.get(pid);
		if (!of || !b) {
			return undefined;
		}
		const st = gridironState(of, b);
		const sk = skeleton(b, st.posed!);
		const down = (l: Limb) =>
			st.z + Math.min(l.end.u - b.ankleH, (l.tip ?? l.end).u - b.ankleR) < DOWN;
		return {
			sk,
			on: (p) => bodyPoint(st, p),
			down: [down(sk.legR), down(sk.legL)],
			ankle: b.ankleH,
			leg: legOf(b),
		};
	},
	apart: (tl, tr, t) => {
		const { part, play } = tr as Man;
		const me = spotOf(play, part, t);
		let d = Infinity;
		for (const o of play.parts) {
			if (o !== part) {
				const s = spotOf(play, o, t);
				d = Math.min(d, (s.x - me.x) ** 2 + (s.y - me.y) ** 2);
			}
		}
		return Math.sqrt(d);
	},
	leg: (tl, pid) => {
		const b = (tl as Told).bodies.get(pid);
		return b ? legOf(b) : 3;
	},
};

// What is to do for the men of a play over the next step of it from `t` (see
// men.ts moverAhead), a bit at a time.
export const nflSelvesAhead = (
	play: Play | undefined,
	bodies: Bodies,
	t: number,
	cut = false,
): (() => void)[] => {
	if (!play?.nfl) {
		return [];
	}
	const tl = toldOf(play, bodies);
	return moverAhead(
		GAME,
		tl,
		[...tl.tracks.keys()].filter((pid) => bodies.has(pid)),
		t,
		cut,
	);
};

// A man who is all his own: what the play has him as is worked out only so often
// (ms), nothing of it being seen but what he has on his head and in his hands.
const AS_WAS_MS = 100;
type AsWas = {
	from: number;
	st: FieldPlayerState;
	own: PlayerState;
};
// Him at `t`, as he was a moment ago but for where he is (see evaluate.ts
// momentAt) - or nothing, if the play has a hand in him yet.
export const nflAsWas = (
	play: Play,
	pid: number,
	t: number,
): FieldPlayerState | undefined => {
	const tl = plays.get(play);
	const was = tl?.asWas.get(pid);
	// (The arm he has the ball in is seen.)
	if (!was || was.st.ball || t < was.from || t >= was.from + AS_WAS_MS) {
		return undefined;
	}
	const me = selfOf(tl!, pid, t);
	if (!me || me.w < 1) {
		return undefined;
	}
	was.st = { ...was.st, x: me.x, y: me.y };
	return was.st;
};
// (Asked for more than once of one moment.)
const selfOf = (tl: Told, pid: number, t: number) => {
	const had = tl.selves.get(pid);
	if (had?.t === t) {
		return had.is;
	}
	const is = selfAt(tl, pid, t);
	tl.selves.set(pid, { t, is });
	return is;
};

// WHAT HIS ARMS DO THAT IS THE PLAY'S, on his own shoulders, whatever the rest of
// him is doing: the ball tucked away in one, or in both up at his chest; the
// pocket made for a handoff, or made believe; one put out at a man, or up to call
// for it. Not out for the ball: that is his whole body's (see reachesOf).
const NO_ARMS = [false, false] as const;
const armsBy = (
	play: Play,
	part: Part,
	l: Leg,
): readonly [R: boolean, L: boolean] => {
	if (isReach(l) && reachIn(play, part, l)) {
		return NO_ARMS;
	}
	const ball = l.ball ? HELD[l.ball] : undefined;
	const does =
		l.arms ?? (l.move === "handOff" || isReach(l) ? l.move : undefined);
	const arms = does ? armsOf(does, l.mirrored) : NO_ARMS;
	return ball ? [ball[0] || arms[0], ball[1] || arms[1]] : arms;
};
// Which of his arms that is then, and how much of it each is.
// (Of each leg of his, whether each is: worked out once. None of them: nothing.)
const armsIn = new WeakMap<Part, (readonly [boolean, boolean])[] | undefined>();
const holds = (play: Play, part: Part, t: number) => {
	if (!armsIn.has(part)) {
		const all = part.legs.map((l) => armsBy(play, part, l));
		armsIn.set(part, all.some((x) => x[0] || x[1]) ? all : undefined);
	}
	const arms = armsIn.get(part);
	if (!arms) {
		return undefined;
	}
	const r = muchOf(part, t, (_, k) => arms[k]![0]);
	const l = muchOf(part, t, (_, k) => arms[k]![1]);
	return r > 0 || l > 0
		? r >= l
			? { hand: "R" as const, w: r, both: l > 0, other: l }
			: { hand: "L" as const, w: l, both: r > 0, other: r }
		: undefined;
};

// HIS HANDS ON THE BALL AS IT GETS THERE: he has them there himself but for an
// inch or a few, and those are made up over the last of it (ms), and let go of
// again as he has it. His palms to it, his fingers up - or down, one he takes
// low.
const ON_BEFORE = 260;
const ON_STAYS = 60;
const ON_AFTER = 260;
const WRISTS_APART = 0.3;
const LOW = [3, 4] as const;
const HANDS_OPEN = 160;
const easeIn = (x: number) => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
const unitOf = (f: number, s: number, u: number): V3 => {
	const l = Math.hypot(f, s, u) || 1;
	return v3(f / l, s / l, u / l);
};
const caughtAt = (play: Play, part: Part, t: number): Hands | undefined =>
	reachesOf(play, part).find(
		(h) => h.ball && t > h.t - ON_BEFORE && t < h.t + ON_STAYS + ON_AFTER,
	);
const onIt = (
	play: Play,
	part: Part,
	h: Hands,
	t: number,
	at: { x: number; y: number; z: number; yaw: number },
): { R: HandOn; L: HandOn } | undefined => {
	const w =
		t < h.t
			? easeIn((t - h.t + ON_BEFORE) / (ON_BEFORE - 20))
			: easeIn(1 - (t - h.t - ON_STAYS) / ON_AFTER);
	if (w <= 0) {
		return undefined;
	}
	// (Along with him once he has it.)
	const [from, to] = [
		spotIn(play, part, h.t),
		spotIn(play, part, Math.max(t, h.t)),
	];
	const c = Math.cos(at.yaw);
	const s = Math.sin(at.yaw);
	// (Off the ball the way he faces himself: where it is in them after, it is as
	// it comes to them.)
	const ball = h.ball!;
	const dx = ball.x + to.x - from.x - at.x;
	const dy = ball.y + to.y - from.y - at.y;
	const mid = v3(
		dx * c + dy * s - IN_HANDS.f,
		dx * s - dy * c,
		ball.z - IN_HANDS.u - at.z,
	);
	const low = 1 - easeIn((h.wrists.z - LOW[0]) / (LOW[1] - LOW[0]));
	const hand = (side: 1 | -1): HandOn => ({
		at: v3(mid.f, mid.s + side * WRISTS_APART, mid.u),
		fingers: unitOf(0.55 + 0.3 * low, -side * 0.12, 0.8 - 1.3 * low),
		palm: unitOf(0.55, -side * 0.75, -0.1 + 0.6 * low),
		elbow: unitOf(-0.3, side * 0.55, -0.75),
		w,
		lay: Math.min(
			1,
			w + easeIn((t - h.t + ON_BEFORE + HANDS_OPEN) / 400) * 0.3,
		),
	});
	return { R: hand(-1), L: hand(1) };
};
// UP FOR A HIGH ONE by what his hands are short of it, off the ground no longer
// than a man is who goes up that far (ft, a second): from how he has himself as
// it gets there.
const HOP_FROM = 5.8;
const HOP_MOST = 1.1;
const hopOf = (
	tl: Told,
	st: FieldPlayerState,
	{ play, part }: Man,
	h: Hands,
	body: Body,
	own: PlayerState,
): number => {
	if (h.hop !== undefined || h.ball!.z < HOP_FROM) {
		return h.hop ?? 0;
	}
	const me = selfOf(tl, st.id, h.t);
	if (!me || me.w < 1) {
		return 0;
	}
	const at = { ...own, x: me.x, y: me.y, z: 0, yaw: me.yaw };
	const as = movedOnto(own.posed!, movedSelf(me.j, 1), at);
	as.feetAt = undefined;
	let hop = 0;
	// (Twice: nearer to it his arms go up straighter.)
	for (let k = 0; k < 2; k++) {
		const on = onIt(play, part, h, h.t, { ...at, z: hop })!;
		const sk = skeleton(body, {
			...as,
			holdOn: { lean: 0, knee: 0, nod: 0, ...on },
		});
		hop += on.R.at.u - (sk.armR.end.u + sk.armL.end.u) / 2;
	}
	h.hop = Math.min(HOP_MOST, Math.max(0, hop));
	return h.hop;
};
// Where the ball is caught, and thrown from: his hands as he has them himself.
// (See evaluate.ts HandsOf.)
export const nflHandsOf =
	(bodies: Bodies): HandsOf =>
	(st, gets, gives) => {
		const body = bodies.get(st.id);
		if (!body) {
			return undefined;
		}
		const from = gives?.play.parts.find((p) => p.pid === st.id);
		if (from && throwAt(gives!.play, from, gives!.t, 10, 10)) {
			// (Out of his hand as he has it himself.)
			const ball = gridironBall(
				{ t: 0, players: [st] } as unknown as Parameters<
					typeof gridironBall
				>[0],
				new Map([
					[st.id, { st: nflSelf(gives!.play, st, body, gives!.t), body }],
				]),
			);
			return ball && { ...ball.at, axis: ball.axis };
		}
		const part = gets?.play.parts.find((p) => p.pid === st.id);
		const h =
			part &&
			reachesOf(gets!.play, part).find(
				(q) => q.ball && Math.abs(q.t - gets!.t) < 5,
			);
		if (h) {
			const c = Math.cos(st.yaw);
			const s = Math.sin(st.yaw);
			return { ...h.ball!, axis: { x: 0.756 * c, y: 0.756 * s, z: 0.655 } };
		}
		const own = gridironState(st, body);
		const ball = gridironBall(
			{ t: 0, players: [st] } as unknown as Parameters<typeof gridironBall>[0],
			new Map([[st.id, { st: own, body }]]),
		);
		return ball && { ...ball.at, axis: ball.axis };
	};

// HIS EYES ON IT, one coming to him, from so long before it gets there (ms) till
// he has it.
const EYES_FROM = 1100;
const EYES_EASE = 250;
const watching = (
	play: Play,
	part: Part,
	t: number,
): { at: Pt; w: number } | undefined => {
	const h = reachesOf(play, part).find(
		(q) => t > q.t - EYES_FROM && t < q.t + EYES_EASE,
	);
	if (!h) {
		// (Where he throws it.)
		const x = throwAt(play, part, t, EYES_FROM, EYES_EASE * 3);
		return (
			x && {
				at: x.to,
				w: Math.min(
					easeIn((t - x.t + EYES_FROM) / EYES_EASE),
					easeIn((x.t + EYES_EASE * 3 - t) / EYES_EASE),
				),
			}
		);
	}
	const k = play.ball.findLastIndex((b) => b.t0 <= Math.min(t, h.t - 1));
	const b = play.ball[k];
	if (b?.kind !== "fly") {
		return undefined;
	}
	const at = t < h.t ? flightOf(play, k, t).at : (h.ball ?? h.wrists);
	return {
		at,
		w: Math.min(
			easeIn((t - h.t + EYES_FROM) / EYES_EASE),
			easeIn((t - b.t0) / EYES_EASE),
			easeIn((h.t + EYES_EASE - t) / EYES_EASE),
		),
	};
};

// ON THE TURF, NOT IN IT: down on it, or getting up off it, his pads and his helmet
// lie on it, his elbows, hands and knees too - as deep as each of them is on him
// (feet) - however little his own body is built like the one he learned on. (His
// joints `j` written over; how much further up he has to be is given back.)
const PADS = [0.42, 0.45, 0.5, 0.3] as const;
// (On the ball, if he has it.)
const ON_BALL = 0.3;
const LIMB = [0.2, 0.15, 0.15] as const;
const LIMBS = [
	["armL", [11, 13, 15, 17]],
	["armR", [12, 14, 16, 18]],
	["legL", [0, 2, 4, 6]],
	["legR", [1, 3, 5, 7]],
] as const;
// (On his feet, how high the rest of him is comes from them. Going down it is his
// hips the rest of him goes by, `down` of the way: a leg up behind him, or the other
// one the lower, is not him dropped or lifted.)
const BY_HIPS = [0.1, 0.5] as const;
const offTurf = (
	body: Body,
	j: Float32Array,
	z0: number,
	down: number,
	ball: number,
): number => {
	const hips = ((j[1]! + j[4]!) / 2) * (body.thigh + body.shin) + body.ankleH;
	const by = easeIn((down - BY_HIPS[0]) / (BY_HIPS[1] - BY_HIPS[0]));
	const { sk } = carriedOn(body, j);
	let z = z0 + (hips - sk.pelvis.u) * by;
	z += Math.max(
		0,
		PADS[0] - z - sk.pelvis.u,
		PADS[1] + ON_BALL * ball - z - sk.chest.u,
		PADS[2] - z - sk.head.u,
		PADS[3] - z - Math.min(sk.armL.root.u, sk.armR.root.u),
	);
	// (Up on a knee, his thigh is under him: his hips are as high as it is long. It
	// is only a leg lying more along the turf that goes out over it instead.)
	let kneels = 0;
	for (const { root, mid } of [sk.legL, sk.legR]) {
		const steep = (root.u - mid.u) / body.thigh;
		kneels = Math.max(
			kneels,
			(LIMB[0] - z - mid.u) * easeIn((steep - 0.5) / 0.3),
		);
	}
	z += kneels;
	for (const [limb, at] of LIMBS) {
		const { root, mid, end, tip } = sk[limb];
		const his = [root, mid, end, tip ?? end] as const;
		let u = z + root.u;
		for (const [k, least] of LIMB.entries()) {
			const from = his[k]!;
			const to = his[k + 1]!;
			const f = to.f - from.f;
			const s = to.s - from.s;
			const h = to.u - from.u;
			// (Each length of it the way it goes, but no further down than the turf
			// lets it: that much more out over it - ahead of him, if straight down.)
			const flat = Math.hypot(f, s);
			const long = Math.max(1e-3, Math.hypot(flat, h));
			const up = Math.max(h, Math.min(long * 0.98, least - u));
			const out = Math.sqrt(long * long - up * up);
			const go = flat > 0.05 ? out / flat : 0;
			const p = at[k]! * 3;
			const q = at[k + 1]! * 3;
			j[q] = j[p]! + (s * go) / LEG;
			j[q + 1] = j[p + 1]! + up / LEG;
			j[q + 2] = j[p + 2]! + (flat > 0.05 ? f * go : out) / LEG;
			u += up;
		}
	}
	// (As high as that, whichever foot of his is the lower now.)
	return z + sk.pelvis.u - carriedOn(body, j).sk.pelvis.u - z0;
};
// The ball where he has it on his feet, all the way down and up again: his arm is
// held to his ribs, not hung from his shoulders - from so far down on.
const TUCKED_BY = 0.3;
const tucked = (st: FieldPlayerState, body: Body): Posed =>
	gridironState(
		{
			...st,
			move: "jog",
			phase: 0,
			z: 0,
			steps: undefined,
			from: st.from && { ...st.from, move: "jog", phase: 0, rate: undefined },
		},
		body,
	).posed!;
// (His head round from his chest, no further than this, degrees.)
const LOOK_MOST = 70;
const turned = (a: number) =>
	(((((a * 180) / Math.PI + 180) % 360) + 360) % 360) - 180;
// The play's man at `t` as the engine has him (see gridiron.ts), moving himself
// as much as he does then.
export const nflSelf = (
	play: Play | undefined,
	st: FieldPlayerState,
	body: Body,
	t: number,
	eyes?: Pt,
): PlayerState => {
	const tl = play && plays.get(play);
	const man = tl?.tracks.get(st.id) as Man | undefined;
	const me = man && selfOf(tl!, st.id, t);
	if (!me) {
		return gridironState(st, body);
	}
	const all = me.w >= 1;
	const was = tl!.asWas.get(st.id);
	const known = was?.st === st ? was.own : undefined;
	const own = known ?? gridironState(st, body);
	if (all && !known) {
		// (Not all twenty-two of them in one picture, each time: a tenth of them.)
		const on = was && t - was.from < 2 * AS_WAS_MS;
		const from = on ? t : t - (st.id % 10) * (AS_WAS_MS / 10);
		tl!.asWas.set(st.id, { from, st, own });
	}
	// (Only partly his own: from where the play has him.)
	const part = all ? me : (selfAt(tl!, st.id, t, own) ?? me);
	// (One of him made, and what is his own put on that: a man of every picture.)
	const at = { ...own };
	if (all) {
		at.x = me.x;
		at.y = me.y;
		at.yaw = me.yaw;
	}
	// (Up off the ground he is that much up himself: not by the play as well.)
	at.z *= 1 - part.w;
	const sees = eyes ? { at: eyes, w: 1 } : watching(play!, man!.part, t);
	const far = turned(yawOf(play!, man!.part, t) - at.yaw);
	const to = sees
		? far +
			(turned(Math.atan2(sees.at.y - at.y, sees.at.x - at.x) - at.yaw) - far) *
				sees.w
		: far;
	const arm = holds(play!, man!.part, t);
	let down = 0;
	for (const f of fallsOf(play!, man!.part)) {
		down = Math.max(down, downAt(f, t));
	}
	if (down > 0) {
		at.z += offTurf(body, part.j, at.z, down, arm?.w ?? 0) * part.w;
	}
	const trunk = trunkOf(part.j);
	const look = to + trunk.twist;
	const moved = movedSelf(part.j, part.w);
	const posed = movedOnto(own.posed!, moved, at, trunk);
	posed.feetAt = undefined;
	const caught = caughtAt(play!, man!.part, t);
	if (caught) {
		const s = (t - caught.t) / 1000;
		at.z += Math.max(0, hopOf(tl!, st, man!, caught, body, own) - 16.1 * s * s);
	}
	const hands = caught && onIt(play!, man!.part, caught, t, at);
	if (arm) {
		posed.moved!.arm = {
			...arm,
			...(down > 0 && {
				as: { posed: tucked(st, body), w: easeIn(down / TUCKED_BY) },
			}),
		};
	}
	if (hands) {
		posed.holdOn = { lean: 0, knee: 0, nod: 0, ...hands };
	}
	at.look =
		(own.look ?? 0) * (1 - part.w) +
		Math.max(-LOOK_MOST, Math.min(LOOK_MOST, look)) * part.w;
	at.moved = moved;
	at.posed = posed;
	return at;
};
