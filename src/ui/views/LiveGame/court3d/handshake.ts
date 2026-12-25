import type { Blend, PlayerState } from "./evaluate.ts";
import { COURT_W, type Pt, type Side, other, benchEnd } from "./geometry.ts";

// THE HANDSHAKE LINE after a college game. The horn, the celebrating done,
// both teams - every man dressed, off the bench too, then the coaches -
// get into a line along the sideline in front of the scorer's table, and
// the two lines walk past each other, right shoulder to right shoulder,
// every man slapping or shaking the hand of every man of theirs. Past the
// last of them, each walks on and off the floor at that end, by the
// benches, to the locker room.
//
// Worked out once, when the director stages the end of the game (see its
// gameOver): who is in each line and in what order, where each sets off
// from and when, and when the heads of the two lines meet - put down with
// the moment (CourtTimeline.line). Where a man is at any time after is
// worked out from that alone (see lineAt), so every device draws the same
// line, and nothing is kept a frame.
//
// The left team (display team 0, its bench at the left) walks toward the
// right on the table side; the right team the other way, a little further
// out on the floor: so each holds out his right hand toward the other. Each
// line forms up in front of its own bench, the men off the bench at the
// back of it.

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
const JOIN_PACE = 4.4;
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
const OFF_PACE = 3.6;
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

// One man in a line: his team, his place in it (0 the head), where he sets
// off for it from and when.
export type LineMan = {
	pid: number;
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
	// well as the men listed.
	n: [number, number];
	// The players, staged by the director (the staff are added by the
	// picture - see crew.ts lineStaff).
	men: LineMan[];
	// Whose line ends early (the winners' top scorer, off for his interview
	// - see the director's interviewStar), and when: through it.
	until?: Record<number, number>;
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

// His place in his line at t (ms): where it has walked to by then.
const spotAt = (meet: number, team: Side, k: number, t: number): Pt => ({
	x: MID + dirOf(team) * ((LINE_PACE * (t - meet)) / 1000 - k * LINE_GAP),
	y: fileY(team),
});
// When he and the j-th of theirs come by each other (ms).
const passAt = (meet: number, k: number, j: number): number =>
	meet + (((k + j) * LINE_GAP) / (2 * LINE_PACE)) * 1000;

// When, setting off from `from` at `set`, he gets to his place in his line
// - walking to where it will be then, not where it is (ms).
export const joinAt = (
	meet: number,
	team: Side,
	k: number,
	from: Pt,
	set: number,
): number => {
	const Q = spotAt(meet, team, k, set);
	const wx = Q.x - from.x;
	const wy = Q.y - from.y;
	const V = LINE_PACE;
	const U = JOIN_PACE;
	const a = V * V - U * U;
	const b = 2 * V * dirOf(team) * wx;
	const c = wx * wx + wy * wy;
	const tau = (-b - Math.sqrt(Math.max(0, b * b - 4 * a * c))) / (2 * a);
	return set + Math.max(0, tau) * 1000;
};

// When the heads of the two lines meet: late enough that each man is in
// his place before the first of theirs comes by.
export const meetFor = (t0: number, men: readonly LineMan[]): number => {
	let meet = t0 + MEET_SOONEST;
	for (let it = 0; it < 8; it++) {
		let next = meet;
		for (const m of men) {
			const ta = joinAt(meet, m.team, m.k, m.from, m.set);
			next = Math.max(next, ta + JOIN_LEAD - (passAt(meet, m.k, 0) - meet));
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

// When he is through the line, past the last of theirs (ms), and where.
export const lineThrough = (
	line: HandshakeLine,
	m: Pick<LineMan, "k" | "team">,
): { t: number; at: Pt } => offLegs(line, m.k, m.team)[0]!;

// HIM IN THE LINE AT t: undefined before he sets off for it (as he was) -
// or after his line ends early (see until). `easeFrom`: just set off, when
// he did: drawn eased out of how he was then (see lineState). `gone`: off
// the floor.
export type LineAt = {
	x: number;
	y: number;
	yaw: number;
	anim: "walk" | "shakeWalk";
	phase: number;
	moving: boolean;
	stepLen?: [number, number];
	from?: { anim: "walk" | "shakeWalk"; phase: number; w: number };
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
	const until = line.until?.[m.pid];
	if (until !== undefined && t >= until) {
		return undefined;
	}
	const phase = ((t - m.set) / 1000) * WALK_BEAT;
	const along = dirOf(m.team) > 0 ? 0 : Math.PI;
	const ta = joinAt(line.meet, m.team, m.k, m.from, m.set);
	const ease = t - m.set < EASE_IN_MS ? { easeFrom: m.set } : {};
	if (t < ta) {
		// On his way to his place in it.
		const J = spotAt(line.meet, m.team, m.k, ta);
		const u = ta > m.set ? (t - m.set) / (ta - m.set) : 1;
		return {
			x: m.from.x + (J.x - m.from.x) * u,
			y: m.from.y + (J.y - m.from.y) * u,
			yaw: Math.atan2(J.y - m.from.y, J.x - m.from.x),
			anim: "walk",
			phase,
			moving: true,
			stepLen: stepOf(JOIN_PACE),
			...ease,
		};
	}
	const nOther = line.n[other(m.team)];
	const first = passAt(line.meet, m.k, 0);
	const last = passAt(line.meet, m.k, nOther - 1);
	const legs = offLegs(line, m.k, m.team);
	if (t < legs[0]!.t) {
		// In his line, his hand out to each of theirs as they come by.
		const P = spotAt(line.meet, m.team, m.k, t);
		const join = Math.atan2(P.y - m.from.y, P.x - m.from.x);
		const a0 = first - ARM_BEFORE;
		const a1 = last + ARM_AFTER;
		const out = t >= a0 && t < a1;
		const w = out
			? 1 - Math.min(1, (t - a0) / ARM_MS)
			: t >= a1
				? 1 - Math.min(1, (t - a1) / ARM_MS)
				: 0;
		return {
			x: P.x,
			y: P.y,
			yaw: ta > m.set ? turnTo(join, along, (t - ta) / TURN_MS) : along,
			anim: out ? "shakeWalk" : "walk",
			phase,
			moving: true,
			stepLen: stepOf(LINE_PACE),
			...(w > 0
				? { from: { anim: out ? "walk" : "shakeWalk", phase, w } }
				: {}),
			...(ta <= m.set ? ease : {}),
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
			const x = Math.min(COURT_W, Math.max(0, spotAt(line.meet, team, k, t).x));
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

// The man in the line, if he is in it.
export const lineManOf = (
	line: HandshakeLine,
	pid: number,
): LineMan | undefined => {
	for (const m of line.men) {
		if (m.pid === pid) {
			return m;
		}
	}
	return undefined;
};

// HIM AT t, IN THE LINE (see lineAt) - eased out of how he was as he set
// off (`was`, at a time: his own state then, however he is drawn).
export const lineState = (
	line: HandshakeLine,
	m: LineMan,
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
