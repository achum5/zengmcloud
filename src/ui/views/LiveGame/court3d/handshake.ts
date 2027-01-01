import type { Blend, PlayerState } from "./evaluate.ts";
import { COURT_W, type Pt, type Side, other, benchEnd } from "./geometry.ts";
import { runMs } from "./motion.ts";

// THE HANDSHAKE LINE after a college game. The horn, the celebrating done,
// both teams - every man dressed, off the bench too, then the coaches -
// get into a line along the sideline in front of the scorer's table, and
// the two lines walk past each other, right shoulder to right shoulder,
// every man slapping or shaking the hand of every man of theirs. Past the
// last of them, each walks on and off the floor at that end, by the
// benches, to the locker room.
//
// Worked out once, when the director stages the end of the game (see its
// gameOver): who is in each line and in what order, where in it each stands
// waiting, and when the heads of the two lines meet - put down with the
// moment (CourtTimeline.line). The players walk it on their own runs, staged
// by the director as every other walk of theirs is (see its handshakeLine),
// so each goes into it from wherever the game really left him, on his own
// feet. The coaches, who have no runs, are where lineAt has them.
//
// The left team (display team 0, its bench at the left) walks toward the
// right on the table side; the right team the other way, a little further
// out on the floor: so each holds out his right hand toward the other. Each
// line forms up in front of its own bench, the men off the bench at the
// back of it, and stands there till the two set off past each other.

// Each line's men this far apart (feet, one behind the next), walking at
// this pace (feet a second) - so a hand comes past every S / (2 V) seconds.
export const LINE_GAP = 2.4;
export const LINE_PACE = 2.1;
// The two lines this far out on the floor from the sideline (the middle
// between them, feet) and this far apart (middle to middle, feet): each
// one's right hand out to the side meets the other's.
export const LINE_Y = 3.4;
export const LINE_APART = 2.1;
// Getting into his place in his line, he walks this quick (feet a second).
export const JOIN_PACE = 4.4;
// Into his place this long (ms) before the first of theirs comes by - or
// the heads of the lines meet later.
const JOIN_LEAD = 700;
// The heads of the two lines meet at the middle of the floor no sooner
// than this long after the line starts (ms).
const MEET_SOONEST = 2600;
// Past the last of theirs, he walks on in his line this long (ms), then
// on round the corner of the floor by the benches and off it, at this
// pace - and is gone (feet along the floor and across it: the corner, and
// where he goes out, at the foot of the stands past the end of the bench).
const LINE_ON = 600;
export const OFF_PACE = 3.6;
const OFF_CORNER: Pt = { x: 2, y: -1 };
const OFF_OUT: Pt = { x: -11, y: -5.5 };
// Walking, his steps go round this often (strides a second - a walk's: see
// poses.ts STEP_BEAT) and are this long at full length (feet - the walk's).
const WALK_BEAT = 0.9;
const WALK_STRIDE = 4.8;
// Turned into his line, and round the corner, over this long (ms).
const TURN_MS = 350;
const ARM_MS = 300;
// His hand out from this long before the first of theirs comes by (ms) to
// this long after the last one has.
const ARM_BEFORE = 600;
const ARM_AFTER = 250;

// A college bench's assistant coaches (Alex 12-06): sat in the chairs at
// its end nearest the table (see benchChairs.ts chairRange), and walking at
// the back of the line behind the head coach - so each team's staff in it.
export const ASSISTANTS = 3;
export const STAFF_IN_LINE = 1 + ASSISTANTS;

// The heads of the two lines wait this far short of the middle of the floor
// (feet); the last man of each no nearer the end of the floor than this.
const HEAD_BACK = 2.4;
const TAIL_IN = 2.5;

// One man in a line: his team, his place in it (0 the head), where he sets
// off for it from and when.
export type LineMan = {
	team: Side;
	k: number;
	from: Pt;
	set: number;
};
export type HandshakeLine = {
	// When the line starts (ms): the celebrating done.
	t0: number;
	// When the heads of the two lines meet at the middle of the floor.
	meet: number;
	// How many in each line, the staff at the back (STAFF_IN_LINE each) as
	// well as the players.
	n: [number, number];
	// Where each place in each line waits (feet along the way it walks, from
	// the middle of the floor): see standsOf.
	stands: [number[], number[]];
};

const MID = COURT_W / 2;
const dirOf = (team: Side): 1 | -1 => (benchEnd(team) === 0 ? 1 : -1);
export const fileY = (team: Side): number =>
	LINE_Y + (benchEnd(team) === 0 ? -LINE_APART / 2 : LINE_APART / 2);
// (The left team's way off at the right end; the right team's at the left.)
const offAt = (team: Side, p: Pt): Pt =>
	benchEnd(team) === 1 ? p : { x: COURT_W - p.x, y: p.y };

// The way off the floor after a game that has no line (see mingle.ts), each
// team round its own end of the benches: the corner, and out.
export const wayOff = (team: Side): readonly [Pt, Pt] => [
	offAt(other(team), OFF_CORNER),
	offAt(other(team), OFF_OUT),
];

// So far along the way his line walks, on the floor.
export const lineX = (team: Side, along: number): number =>
	MID + dirOf(team) * along;
const inFile = (team: Side, along: number): Pt => ({
	x: lineX(team, along),
	y: fileY(team),
});
// How far along his place in his line is at t (ms), the line walking.
const alongAt = (meet: number, k: number, t: number): number =>
	(LINE_PACE * (t - meet)) / 1000 - k * LINE_GAP;
const spotAt = (meet: number, team: Side, k: number, t: number): Pt =>
	inFile(team, alongAt(meet, k, t));
// When he and the j-th of theirs come by each other (ms).
const passAt = (meet: number, k: number, j: number): number =>
	meet + (((k + j) * LINE_GAP) / (2 * LINE_PACE)) * 1000;

// WHERE EACH WAITS, the line forming up: straight over into it from where he
// is, as near as the man ahead of him leaves room for - and far enough up
// that all `n` of them, the coaches too, have room behind him.
export const standsOf = (
	team: Side,
	men: readonly { from: Pt }[],
	n: number,
): number[] => {
	const out: number[] = [];
	for (let k = 0; k < n; k++) {
		const room = TAIL_IN - MID + (n - 1 - k) * LINE_GAP;
		const from = men[k]?.from;
		const own = from ? dirOf(team) * (from.x - MID) : Infinity;
		out.push(
			Math.min(
				k === 0 ? -HEAD_BACK : out[k - 1]! - LINE_GAP,
				Math.max(own, room),
			),
		);
	}
	return out;
};

// How long a way takes him (ms), straight on round each corner of it and at
// the line's pace at the end of it, or - `stop` - pulled up there.
const wayMs = (way: readonly Pt[], stop: boolean): number => {
	let ms = 0;
	for (let i = 1; i < way.length; i++) {
		const A = way[i - 1]!;
		const B = way[i]!;
		ms += runMs(
			Math.hypot(B.x - A.x, B.y - A.y),
			JOIN_PACE,
			i === 1 ? 0 : JOIN_PACE,
			1,
			i < way.length - 1 ? JOIN_PACE : stop ? 0 : LINE_PACE,
		);
	}
	return ms;
};

// HOW HE GETS INTO IT: to `to`, there at `at` (ms), and walking in his place
// from `on` - where he waits, if he is there before his place comes up to it;
// else, the line gone on by then, up to his place in it, wherever that is.
// (`via`: what he has to go round on the way, up off the bench.)
export type Joins = { to: Pt; at: number; on: number };
export const joins = (
	line: Pick<HandshakeLine, "meet" | "stands">,
	m: LineMan,
	via: readonly Pt[] = [],
): Joins => {
	const { meet } = line;
	const stand = line.stands[m.team][m.k]!;
	const to = inFile(m.team, stand);
	const at = m.set + wayMs([m.from, ...via, to], true);
	const on = meet + ((stand + m.k * LINE_GAP) / LINE_PACE) * 1000;
	if (at <= on) {
		return { to, at, on };
	}
	// (He goes quicker than it does: the first he can be there.)
	const late = (t: number) =>
		m.set + wayMs([m.from, ...via, spotAt(meet, m.team, m.k, t)], false) - t;
	let lo = on;
	let hi = Math.max(on, m.set) + 60_000;
	for (let i = 0; i < 24; i++) {
		const mid = (lo + hi) / 2;
		if (late(mid) > 0) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return { to: spotAt(meet, m.team, m.k, hi), at: hi, on: hi };
};

// When the heads of the two lines meet: late enough that each man is in
// his place before the first of theirs comes by.
export const meetFor = (
	t0: number,
	stands: HandshakeLine["stands"],
	men: readonly (LineMan & { via?: readonly Pt[] })[],
): number => {
	let meet = t0 + MEET_SOONEST;
	for (let it = 0; it < 8; it++) {
		let next = meet;
		for (const m of men) {
			const { at } = joins({ meet, stands }, m, m.via);
			next = Math.max(next, at + JOIN_LEAD - (passAt(meet, m.k, 0) - meet));
		}
		if (next - meet < 1) {
			break;
		}
		meet = next;
	}
	return meet;
};

// The line's order for one team's men: the furthest along the way it
// walks first (so few walk through each other getting into it).
export const lineOrder = <T extends { from: Pt }>(
	team: Side,
	men: readonly T[],
): T[] => [...men].sort((a, b) => dirOf(team) * (b.from.x - a.from.x));

// The way he goes off: on out of his line, round the corner of the floor
// by the benches and off it - each corner of it and when he is at it (ms).
type Leg = { at: Pt; t: number };
const offLegs = (line: HandshakeLine, k: number, team: Side): Leg[] => {
	const nOther = line.n[other(team)];
	const out = passAt(line.meet, k, nOther - 1) + LINE_ON;
	const legs: Leg[] = [{ at: spotAt(line.meet, team, k, out), t: out }];
	for (const to of [offAt(team, OFF_CORNER), offAt(team, OFF_OUT)]) {
		const last = legs.at(-1)!;
		legs.push({
			at: to,
			t:
				last.t +
				(Math.hypot(to.x - last.at.x, to.y - last.at.y) / OFF_PACE) * 1000,
		});
	}
	return legs;
};

// Where he walks from his place in it, and when: to the end of it past the last
// of theirs, and on off the floor.
export const lineOff = (
	line: HandshakeLine,
	m: Pick<LineMan, "k" | "team">,
): readonly Leg[] => offLegs(line, m.k, m.team);
// His hand out for theirs, from when to when (ms).
export const handOut = (
	line: HandshakeLine,
	m: Pick<LineMan, "k" | "team">,
): [number, number] => [
	passAt(line.meet, m.k, 0) - ARM_BEFORE,
	passAt(line.meet, m.k, line.n[other(m.team)] - 1) + ARM_AFTER,
];
// Waiting in it, which way he looks: along it.
export const downLine = (team: Side, at: Pt): Pt => ({
	x: at.x + dirOf(team) * 20,
	y: at.y,
});

// A COACH IN THE LINE AT t: undefined before he sets off for it (as he was).
// `easeFrom`: just set off, when he did: drawn eased out of how he was then
// (see lineState). `gone`: off the floor.
type LineAnim = "walk" | "shakeWalk" | "easy";
export type LineAt = {
	x: number;
	y: number;
	yaw: number;
	anim: LineAnim;
	phase: number;
	moving: boolean;
	stepLen?: [number, number];
	from?: { anim: LineAnim; phase: number; w: number };
	easeFrom?: number;
	gone?: true;
};
const turnTo = (a: number, b: number, u: number): number => {
	const k = Math.max(0, Math.min(1, u));
	let d = b - a;
	while (d > Math.PI) {
		d -= 2 * Math.PI;
	}
	while (d < -Math.PI) {
		d += 2 * Math.PI;
	}
	return a + d * k * k * (3 - 2 * k);
};
const stepOf = (v: number): [number, number] => {
	const s = Math.min(1, Math.max(0.2, v / (WALK_BEAT * WALK_STRIDE)));
	return [s, s];
};
export const EASE_IN_MS = 450;
export const lineAt = (
	line: HandshakeLine,
	m: LineMan,
	t: number,
): LineAt | undefined => {
	if (t < m.set) {
		return undefined;
	}
	const J = joins(line, m);
	const along = dirOf(m.team) > 0 ? 0 : Math.PI;
	const over = Math.atan2(J.to.y - m.from.y, J.to.x - m.from.x);
	// (His strides go round only while he walks.)
	const beat = (ms: number) => (ms / 1000) * WALK_BEAT;
	const phase = beat(Math.min(t, J.at) - m.set) + beat(Math.max(0, t - J.on));
	const ease = t - m.set < EASE_IN_MS ? { easeFrom: m.set } : {};
	if (t < J.at) {
		// On his way to where he waits, or to his place in it.
		const u = (t - m.set) / (J.at - m.set);
		return {
			x: m.from.x + (J.to.x - m.from.x) * u,
			y: m.from.y + (J.to.y - m.from.y) * u,
			yaw: over,
			anim: "walk",
			phase,
			moving: true,
			stepLen: stepOf(
				(Math.hypot(J.to.x - m.from.x, J.to.y - m.from.y) * 1000) /
					(J.at - m.set),
			),
			...ease,
		};
	}
	const yaw = turnTo(over, along, (t - J.at) / TURN_MS);
	const since = (t0: number) => 1 - Math.min(1, (t - t0) / ARM_MS);
	if (t < J.on) {
		// Stood waiting for the line to go.
		const w = since(J.at);
		return {
			x: J.to.x,
			y: J.to.y,
			yaw,
			anim: "easy",
			phase: 0,
			moving: false,
			...(w > 0 ? { from: { anim: "walk", phase, w } } : {}),
		};
	}
	const legs = offLegs(line, m.k, m.team);
	if (t < legs[0]!.t) {
		// In his line, his hand out to each of theirs as they come by.
		const P = spotAt(line.meet, m.team, m.k, t);
		const [a0, a1] = handOut(line, m);
		const out = t >= a0 && t < a1;
		const w = out ? since(a0) : t >= a1 ? since(a1) : 0;
		const w0 = J.on > J.at ? since(J.on) : 0;
		const from =
			w > 0
				? { anim: out ? ("walk" as const) : ("shakeWalk" as const), phase, w }
				: w0 > 0
					? { anim: "easy" as const, phase: 0, w: w0 }
					: undefined;
		return {
			x: P.x,
			y: P.y,
			yaw,
			anim: out ? "shakeWalk" : "walk",
			phase,
			moving: true,
			stepLen: stepOf(LINE_PACE),
			...(from ? { from } : {}),
		};
	}
	// On and off the floor.
	for (let i = 1; i < legs.length; i++) {
		const A = legs[i - 1]!;
		const B = legs[i]!;
		if (t >= B.t) {
			continue;
		}
		const u = (t - A.t) / (B.t - A.t);
		const way = Math.atan2(B.at.y - A.at.y, B.at.x - A.at.x);
		const was =
			i === 1
				? along
				: Math.atan2(A.at.y - legs[i - 2]!.at.y, A.at.x - legs[i - 2]!.at.x);
		return {
			x: A.at.x + (B.at.x - A.at.x) * u,
			y: A.at.y + (B.at.y - A.at.y) * u,
			yaw: turnTo(was, way, (t - A.t) / TURN_MS),
			anim: "walk",
			phase,
			moving: true,
			stepLen: stepOf(OFF_PACE),
		};
	}
	const end = legs.at(-1)!;
	return {
		x: end.at.x,
		y: end.at.y,
		yaw: 0,
		anim: "walk",
		phase,
		moving: false,
		gone: true,
	};
};

// THE LINE IN THE PICTURE (see scene.ts aimFor): the stretch of the floor
// (feet along it) the two lines take up at t - every place in each, the
// coaches' at the back too, till its man is through and walking off - so
// the camera has the hands being shaken in the middle of it, not the five
// who were on the floor (through first) or the ball left lying under a
// basket. All of them through, where the last two passed, till the last
// of them is off the floor (they walk out of the picture at the ends);
// then none.
export const lineSpan = (
	line: HandshakeLine,
	t: number,
): { lo: number; hi: number } | undefined => {
	let lo = Infinity;
	let hi = -Infinity;
	for (const team of [0, 1] as const) {
		const nOther = line.n[other(team)];
		for (let k = line.n[team] - 1; k >= 0; k--) {
			// (Through, he walks off - and every man ahead of him is too.)
			if (t >= passAt(line.meet, k, nOther - 1) + LINE_ON) {
				break;
			}
			const at = Math.max(line.stands[team][k]!, alongAt(line.meet, k, t));
			const x = Math.min(COURT_W, Math.max(0, inFile(team, at).x));
			lo = Math.min(lo, x);
			hi = Math.max(hi, x);
		}
	}
	if (lo <= hi) {
		return { lo, hi };
	}
	if (t >= lineEnds(line)) {
		return undefined;
	}
	const x = MID + ((line.n[1] - line.n[0]) * LINE_GAP) / 2;
	return { lo: x, hi: x };
};

// When the last of them, the coaches at the back of each line too, is off
// the floor (ms).
export const lineEnds = (line: HandshakeLine): number =>
	Math.max(
		offLegs(line, line.n[0] - 1, 0).at(-1)!.t,
		offLegs(line, line.n[1] - 1, 1).at(-1)!.t,
	);

// A coach at t, in the line (see lineAt) - eased out of how he was as he set
// off (`was`, at a time: his own state then, however he is drawn).
export const lineState = (
	line: HandshakeLine,
	m: LineMan & { pid: number },
	t: number,
	was: (t: number) => Pick<Blend, "anim" | "phase"> | undefined,
): PlayerState | undefined => {
	const ls = lineAt(line, m, t);
	if (!ls) {
		return undefined;
	}
	const { easeFrom, from, gone, ...rest } = ls;
	let blend: Blend | undefined = from;
	if (easeFrom !== undefined) {
		const u = Math.min(1, (t - easeFrom) / EASE_IN_MS);
		const p = was(easeFrom);
		if (p && u < 1) {
			blend = { anim: p.anim, phase: p.phase, w: 1 - u * u * (3 - 2 * u) };
		}
	}
	return {
		pid: m.pid,
		team: m.team,
		shown: !gone,
		z: 0,
		...rest,
		...(blend ? { from: blend } : {}),
	};
};
