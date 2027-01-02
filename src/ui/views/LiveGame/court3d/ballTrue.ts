// NOTHING MOVES THE BALL BUT WHAT TOUCHES IT. The director lays out where the ball
// has to be and when (whose hands, off which rim, onto which spot of the floor), and
// evaluate.ts evalBall has it there. Between those it was eased, bent and bowed along
// its way: turned in mid-air toward the man who rebounds it, swung round a defender,
// steered round the handler's own knee on the way down to the floor, and stopped dead
// or shot off in one frame wherever a pass met a pair of hands (staged games against
// this same check, 12-26: some 170 times a minute of play).
//
// So as it is drawn, the ball is one of two things at any moment:
//
// ON ITS OWN, it goes straight over the floor and falls the way anything falls, from
// the last thing that touched it to the next: the hand that let it go, the iron, the
// glass and the net (see physics.ts), the floor, the hand that has it next. Only the
// floor, on the way, turns it back up and slows it.
//
// IN SOMEBODY'S HANDS, it comes into them going as it was in the air and leaves them
// going as it will be: they give with a pass as they take it, and draw it back and
// push it out to throw it. The hands go with it all the way (see PlayerState's ride).
//
// For the picture only: when it is caught, thrown and bounced, by whom and where are
// the director's, the same as ever, and nothing here is asked where a game is staged.
import type { BallSeg, CourtTimeline } from "./director.ts";
import { BALL_R, COURT_H, COURT_W, endX, RIM_R, RIM_Z } from "./geometry.ts";
import {
	ballClear,
	ballOfGame,
	ballIndexAt,
	ballLetGoAt,
	type BallState,
	bodyPoint,
	type BounceTimes,
	bounceTimes,
	dribblesHimself,
	type DrawnMan,
	drawnMan,
	evalBall,
	evalPlayer,
	GRAVITY,
	inReachOf,
	knocksLooked,
	ownLegs,
	outOfDrawn,
	outOfMen,
	type PlayerState,
	ROOM_STEP,
	roundHim,
	someoneAt,
	stepOf,
	toBody,
	withBody,
	LEAST_HOPS,
} from "./evaluate.ts";
import { smooth01 } from "./crewSense.ts";
import { FOREARMS } from "./film/throw.ts";
import { floorRollAt } from "./floorRoll.ts";
import { isJumperAnim } from "./jumpers.ts";
import type { Pt3 } from "./geometry.ts";
import {
	intoRim,
	NET_DEPTH,
	ontoRim,
	playAt,
	RING,
	SAMPLE_MS,
	TOUCH,
	upTheNet,
} from "./physics.ts";
import type { Body } from "./poses.ts";
import { shotSince } from "./withinShot.ts";

type BodyFor = (pid: number) => Body;
// (No farther into anybody than this counts for nothing: cloth and skin give, feet.)
const IN_BY = 0.1;
// Where it is and how it goes (feet, feet a second).
type Going = { p: Pt3; v: Pt3 };

// A LITTLE AT A TIME. A man worked out at a moment nobody has asked for him at yet is
// milliseconds of a phone's frame, and a pass over a crowd asks for thirty of them. So
// done ahead (see ballOver) it goes only as far as the next of them, and leaves off
// there; asked again it goes on from there, all it had by then kept.
let few: { had: Set<number>; left: number } | undefined;
const LATER = new Error("The rest of it in the next piece");
const asked = new WeakMap<CourtTimeline, Set<number>>();
const ASKED_KEPT = 4000;
// (So much to a piece, a step of one man's as one of it: see evaluate.ts roundHim.)
const PIECE = 8;
const HIM = 4;
const EVERYBODY = 9e6;
// (True: not asked for yet, and to be worked out now. `what`: him then, or what he is
// worked out from - see roundHim.)
const asksFor = (
	what: number,
	pid: number,
	t: number,
	much: number,
): boolean => {
	if (!few) {
		return false;
	}
	const at = (pid * 1e8 + Math.round(t)) * 8 + what;
	if (few.had.has(at)) {
		return false;
	}
	if (few.left <= 0) {
		throw LATER;
	}
	few.left -= much;
	few.had.add(at);
	return true;
};
const himAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	keep: boolean,
): void => {
	if (!few) {
		return;
	}
	for (const { what, pid: his = EVERYBODY, t: h, much, work } of roundHim(
		tl,
		pid,
		t,
		keep,
	)) {
		if (asksFor(what, his, h, much)) {
			work();
		}
	}
	if (asksFor(0, pid, t, HIM) && keep) {
		evalPlayer(tl, pid, t);
	}
};
const lookAt = (tl: CourtTimeline, pid: number, t: number): void => {
	himAt(tl, pid, t, false);
};
// (The first of what's left, as far as the next man of it.)
const aLittle = (tl: CourtTimeline, todo: (() => void)[]): void => {
	let had = asked.get(tl);
	if (!had || had.size > ASKED_KEPT) {
		had = new Set();
		asked.set(tl, had);
	}
	few = { had, left: PIECE };
	try {
		while (todo.length > 0 && few.left > 0) {
			todo[0]!();
			todo.shift();
		}
	} catch (error) {
		if (error !== LATER) {
			throw error;
		}
	} finally {
		few = undefined;
	}
};
// (evalBall's, and whoever it is with then.)
const ballOf = (tl: CourtTimeline, t: number, bodyFor: BodyFor): BallState => {
	if (few) {
		const i = ballIndexAt(tl, t);
		const seg = tl.ball[i];
		// (Down off his hand and back up to it: him as it leaves it, as it is on
		// the floor and as he has it again, too.)
		const b = bounceTimes(tl, i, t);
		const down = b && t > b.off && t < b.on ? b : undefined;
		const men: [pid: number, t: number][] =
			seg?.kind === "hold"
				? [
						[seg.pid, t],
						...(down
							? [down.off, down.floor, Math.min(down.on, down.over)].map(
									(at): [number, number] => [seg.pid, at],
								)
							: []),
					]
				: seg?.kind === "fly"
					? ([
							...("pid" in seg.from ? [[seg.from.pid, seg.t0]] : []),
							...("pid" in seg.to ? [[seg.to.pid, seg.t1]] : []),
						] as [number, number][])
					: [];
		for (const [pid, at] of men) {
			himAt(tl, pid, at, true);
		}
		// (Loose, whoever is in its way: every man near it since it was.)
		knocksLooked(tl, t, bodyFor, lookAt);
	}
	return evalBall(tl, t, bodyFor);
};

// FREE, from one thing that touches it to the next.
type Leg = { t0: number; t1: number; a: Pt3; b: Pt3 };
const onLeg = ({ t0, t1, a, b }: Leg, t: number): Going => {
	const T = Math.max(1e-3, (t1 - t0) / 1000);
	const s = Math.max(0, Math.min(T, (t - t0) / 1000));
	const u = s / T;
	const up = (b.z - a.z) / T + 0.5 * GRAVITY * T;
	return {
		p: {
			x: a.x + (b.x - a.x) * u,
			y: a.y + (b.y - a.y) * u,
			z: a.z + up * s - 0.5 * GRAVITY * s * s,
		},
		v: {
			x: (b.x - a.x) / T,
			y: (b.y - a.y) / T,
			z: up - GRAVITY * s,
		},
	};
};

// ITS WAY THROUGH THE PIECES OF THE TIMELINE NOBODY HAS IT IN, from the hands it
// leaves to the hands it comes to: every stop on it, what is there to turn it.
type Stop = {
	t: number;
	// (A hand's, worked out once it is asked for: that takes working him out.)
	p: Pt3 | (() => Pt3);
	// On the floor: it comes back up off it, or (`rolls`) stays down and rolls.
	floor?: true;
	rolls?: true;
	// Whose hands.
	pid?: number;
	// Out of them or into them: where it is then on the way the shot and the rim send it
	// (see AS IT REALLY GOES).
	real?: Pt3;
	// From here on to the next, as it was worked out (on the rim, say).
	kept?: (t: number) => Pt3;
	// Lying there from here on.
	lies?: true;
	// Out of the bottom of the net.
	net?: true;
	// Off somebody who was there: so far over.
	by?: { x: number; y: number };
	// An official's from here on: so far off where he has it, at t, as he takes it
	// and throws it.
	his?: (t: number) => Pt3;
};
type Way = {
	stops: Stop[];
	spans: Map<number, Span>;
	// (What it was made of, still the same.)
	first: BallSeg;
	last: BallSeg;
	next: BallSeg | undefined;
};
type Span = {
	from: Stop;
	to: Stop;
	legs: Leg[];
	// Who is in its way: looked at so far (see offMen).
	seen?: Seen;
	// Rolling, from the last of its legs on.
	roll?: { t0: number; t1: number; a: Pt3; b: Pt3; stops: boolean };
};

const ON_FLOOR = BALL_R + 0.15;
// (Somebody this near it, feet, it can come off him.)
const HANDS_BY = 1.3;
// (Turned by more than this between two samples of its way, feet a second, there
// was something there.)
const TOUCHED = 0.6;
// (And up over the ring, held up against as much of its own fall as this: rolling
// along the iron, or sat on it, however softly.)
const ROLLS = 0.4;
const at3 = (pts: readonly number[], j: number): Pt3 => ({
	x: pts[j * 3]!,
	y: pts[j * 3 + 1]!,
	z: pts[j * 3 + 2]!,
});
const pointOf = (s: Stop): Pt3 => {
	if (typeof s.p === "function") {
		s.p = s.p();
	}
	return s.p;
};

type PathSeg = Extract<BallSeg, { kind: "path" }>;
// AS IT REALLY GOES, off the rim or to it: where it is `s` seconds before the play at the
// rim takes it over, or after that lets it go - thrown there, straight on over the floor
// and falling. The hands it comes out of or goes into are drawn where the man ends up,
// a foot or two from there. Nearly always that is on the way all the same; but from under
// the rim, or across it, the way from his hands goes through the iron.
const beforeRim = ({ pts, v0 }: PathSeg, s: number): Pt3 => ({
	x: pts[0]! - v0.x * s,
	y: pts[1]! - v0.y * s,
	z: pts[2]! - v0.z * s - 0.5 * GRAVITY * s * s,
});
const afterRim = ({ pts }: PathSeg, s: number): Pt3 | undefined => {
	const n = pts.length / 3;
	if (n < 2) {
		return undefined;
	}
	const a = at3(pts, n - 2);
	const b = at3(pts, n - 1);
	const h = SAMPLE_MS / 1000;
	return {
		x: b.x + ((b.x - a.x) / h) * s,
		y: b.y + ((b.y - a.y) / h) * s,
		z: b.z + ((b.z - a.z) / h - (GRAVITY * h) / 2) * s - 0.5 * GRAVITY * s * s,
	};
};
// THROWN DOWN: out of his hand over the ring and into it, or onto the iron, in a tenth of
// a second (ms, and feet from the middle of the hoop).
const SLAM_MS = 120;
const SLAM_BY = 1.3;
const slams = (seg: BallSeg | undefined): seg is FlySeg =>
	seg?.kind === "fly" &&
	"pid" in seg.from &&
	!("pid" in seg.to) &&
	seg.t1 - seg.t0 <= SLAM_MS &&
	seg.to.z > RIM_Z &&
	Math.hypot(seg.to.x - ringX(seg.to.x), seg.to.y - COURT_H / 2) < SLAM_BY;
const ringX = (x: number): number => endX(x < COURT_W / 2 ? 0 : 1);
type BounceSeg = Extract<BallSeg, { kind: "bounce" }>;
// When it first and last touches anything in a play at the rim (ms into it), and
// each time after that it is on the floor.
const touchesOf = (
	seg: PathSeg,
): { first?: number; last?: number; floor: number[] } => {
	const { pts, impacts } = seg;
	const n = pts.length / 3;
	const dt = SAMPLE_MS / 1000;
	const hits: number[] = [];
	// (However lightly, where it is known to have been on the iron or the glass.)
	const met = (j: number): boolean => {
		for (let k = 0; impacts && k < impacts.length; k += 4) {
			if (Math.abs(impacts[k]! - j * SAMPLE_MS) < SAMPLE_MS) {
				return true;
			}
		}
		return false;
	};
	for (let j = 1; j < n - 1; j++) {
		const [a, b, c] = [at3(pts, j - 1), at3(pts, j), at3(pts, j + 1)];
		const off =
			Math.hypot(
				a.x - 2 * b.x + c.x,
				a.y - 2 * b.y + c.y,
				a.z - 2 * b.z + c.z + GRAVITY * dt * dt,
			) / dt;
		if (
			met(j) ||
			off > TOUCHED ||
			(b.z > RIM_Z && off > ROLLS * GRAVITY * dt)
		) {
			hits.push(j);
		}
	}
	const floor: number[] = [];
	// (On the floor somewhere between the samples either side.)
	const low = (j: number) =>
		Math.min(pts[j * 3 - 1]!, pts[j * 3 + 2]!, pts[j * 3 + 5]!) < ON_FLOOR;
	while (hits.length > 0 && low(hits.at(-1)!)) {
		const j = hits.pop()!;
		if (floor.length === 0 || floor[0]! - j * SAMPLE_MS > 40) {
			floor.unshift(j * SAMPLE_MS);
		}
	}
	if (hits.length === 0) {
		return { floor };
	}
	// (To the moment, where it was kept.)
	const near = (j: number, way: 1 | -1): number => {
		let best = (j - way) * SAMPLE_MS;
		for (let k = 0; impacts && k < impacts.length; k += 4) {
			const t = impacts[k]!;
			if (Math.abs(t - j * SAMPLE_MS) < SAMPLE_MS) {
				best = way === 1 ? t : Math.max(best, t);
				if (way === 1) {
					break;
				}
			}
		}
		return best;
	};
	return { first: near(hits[0]!, 1), last: near(hits.at(-1)!, -1), floor };
};
// The hops of a loose ball somebody is after, as the director has them (see
// evaluate.ts ballOn): when each comes down (ms into it), then it rolls.
const hopsDown = (seg: BounceSeg, z: number): number[] => {
	const fall = (h: number) => Math.sqrt((2 * Math.max(0.01, h)) / GRAVITY);
	const drop = Math.max(0, z - BALL_R);
	const span = Math.max(0.001, ((seg.t1 - seg.t0) / 1000) * 0.85);
	const dropT = drop > 0.005 ? fall(drop) : 0;
	const hops: number[] = [];
	for (let k = 0; k < seg.hops; k++) {
		hops.push(2 * fall(seg.h0 * 0.42 ** k));
	}
	const all = hops.reduce((s, h) => s + h, 0);
	const room = span - dropT;
	const low =
		dropT + all <= span || all <= 0 ? 1 : Math.max(LEAST_HOPS, room) / all;
	const out = [dropT];
	for (const h of hops) {
		out.push(out.at(-1)! + h * low);
	}
	const quick = Math.max(1, out.at(-1)! / span);
	return out.map((s) => (s * 1000) / quick);
};

const isFree = (
	s: BallSeg | undefined,
): s is Exclude<BallSeg, { kind: "hold" }> =>
	s !== undefined && s.kind !== "hold";
const toMan = (s: BallSeg | undefined): number | undefined =>
	s?.kind === "fly" && "pid" in s.to ? s.to.pid : undefined;

// (Up this high and going nowhere, it is in somebody's hands: feet.)
const ON_HIM = 1.5;
// IN AN OFFICIAL'S HANDS, one spot of the timeline's: they give with it as he takes it
// and as he throws it like anybody's (see offBy).
const officialsStop = (
	stops: readonly Stop[],
	t0: number,
	t1: number,
	at: Pt3,
	goAt: (t: number) => Going | undefined,
): Stop => {
	let give: Give | undefined;
	const still = { p: at, v: { x: 0, y: 0, z: 0 } };
	const his = (t: number): Pt3 => {
		if (!give) {
			const n = stops.findIndex((s) => s.his === his);
			const turn = (when: number) => {
				const go = goAt(when);
				return go && offBy({ t: when, at: { p: at, v: go.v } }, still);
			};
			give = giveOf(
				Math.min(10, (t1 - t0) / 1000),
				n > 0 && !stops[n - 1]!.kept ? turn(t0 - 0.01) : undefined,
				stops[n + 1]?.t === t1 && n + 2 < stops.length ? turn(t1) : undefined,
			);
		}
		const p = { x: 0, y: 0, z: 0 };
		givenAt(give, (t - t0) / 1000, p);
		return p;
	};
	return {
		t: t0,
		p: at,
		his,
		kept: (t) => {
			const by = his(t);
			return { x: at.x + by.x, y: at.y + by.y, z: at.z + by.z };
		},
	};
};
const letGoOf = (
	tl: CourtTimeline,
	seg: BallSeg,
	prev: BallSeg | undefined,
	bodyFor: BodyFor,
): Pt3 => {
	if (prev?.kind === "hold") {
		himAt(tl, prev.pid, seg.t0, true);
	}
	return ballLetGoAt(tl, seg.t0, bodyFor);
};
// (By the game, too: gone on from as another, that has the same pieces of it, and what
// is worked out of them holds on to the game they were worked out in.)
const ways = new WeakMap<CourtTimeline, Map<BallSeg, Way>>();
// (No more of them than this: a game is hundreds.)
const WAYS_KEPT = 32;
// (The first of the pieces it goes through in one go with the i'th.)
const wayStart = (ball: readonly BallSeg[], i: number): number => {
	let k = i;
	while (k > 0 && isFree(ball[k - 1]) && toMan(ball[k - 1]) === undefined) {
		k--;
	}
	return k;
};
const wayOf = (tl: CourtTimeline, i: number, bodyFor: BodyFor): Way => {
	const { ball } = tl;
	const k0 = wayStart(ball, i);
	const first = ball[k0]!;
	let kept = ways.get(tl);
	if (!kept) {
		kept = new Map();
		ways.set(tl, kept);
	}
	const had = kept.get(first);
	if (had) {
		// (More of the game since: its last piece no longer the last.)
		let k = k0;
		while (k < ball.length && ball[k] !== had.last) {
			k++;
		}
		if (k < ball.length && ball[k + 1] === had.next) {
			return had;
		}
	}
	const stops: Stop[] = [];
	const goAt = (t: number) => onWay(tl, way, t, bodyFor);
	const stop = (s: Stop) => {
		const was = stops.at(-1);
		// (At the same time, too, where that is since for ever: a game begins with
		// the ball in an official's hands.)
		if (was && (s.t === was.t || s.t - was.t < 1)) {
			// (One end of a piece and the start of the next: what is said of it
			// last - but on the floor either way.)
			if (was.kept || s.t <= was.t) {
				stops.pop();
				s.t = Math.max(s.t, was.t);
			}
		}
		stops.push(s);
	};
	let k = k0;
	for (; k < ball.length; k++) {
		const seg = ball[k]!;
		if (seg.kind === "hold") {
			break;
		}
		const prev = ball[k - 1];
		const next = ball[k + 1];
		const j = k;
		const end = Math.min(next?.t0 ?? Infinity, "t1" in seg ? seg.t1 : Infinity);
		if (k === k0 && seg.kind !== "path") {
			// Out of whoever's hands had it, or off whoever it went off.
			const real =
				seg.kind === "fly" && next?.kind === "path" && next.t0 - seg.t1 < 1
					? beforeRim(next, (next.t0 - seg.t0) / 1000)
					: undefined;
			stop({
				t: seg.t0,
				p: () =>
					real && slams(seg) && "pid" in seg.from
						? ballOfGame(tl, seg.from.pid, seg.t0 - 1)
						: letGoOf(tl, seg, prev, bodyFor),
				...(real ? { real } : {}),
				pid:
					seg.kind === "fly" && "pid" in seg.from
						? seg.from.pid
						: prev?.kind === "hold"
							? prev.pid
							: undefined,
			});
		} else if (k === k0) {
			stop({
				t: seg.t0,
				p: () => letGoOf(tl, seg, prev, bodyFor),
				pid: prev?.kind === "hold" ? prev.pid : undefined,
			});
		}
		if (seg.kind === "fly") {
			if (seg.t1 <= seg.t0) {
				continue;
			}
			if ("pid" in seg.to) {
				const { pid } = seg.to;
				const real =
					prev?.kind === "path"
						? afterRim(prev, (seg.t1 - prev.t1) / 1000)
						: undefined;
				stop({
					t: seg.t1,
					p: () => ballOf(tl, seg.t1, bodyFor),
					pid,
					...(real ? { real } : {}),
				});
				k++;
				break;
			}
			const { to } = seg;
			// (Somebody's who isn't playing - an official's - till it goes on.)
			if (next && next.t0 > seg.t1 + 1) {
				stop(officialsStop(stops, seg.t1, next.t0, to, goAt));
				stop({ t: next.t0, p: to });
				continue;
			}
			// (In the air with nobody there, it goes on by: only where the next
			// piece of it takes over - or somebody's hand is said to be on it.)
			if (to.z < ON_FLOOR) {
				stop({ t: end, p: { ...to, z: BALL_R }, floor: true });
			} else if (seg.by !== undefined) {
				stop({ t: end, p: to, pid: seg.by });
			} else if (next?.kind !== "path" && ontoRim(to)) {
				// (Onto the iron: that is there whoever is.)
				stop({ t: end, p: ontoRim(to)! });
			} else if (
				next?.kind !== "path" &&
				(!isFree(next) ||
					next.kind === "rest" ||
					seg.off !== undefined ||
					someoneAt(tl, end, to, HANDS_BY, bodyFor, lookAt))
			) {
				// (Off him: out of him as he is drawn, not in the middle of him.)
				const was = stops.at(-1);
				const on = next && "to" in next && !("pid" in next.to) ? next.to : to;
				const off: Stop = {
					t: end,
					p: () => {
						const a = was ? pointOf(was) : to;
						const side = [a.y - on.y, on.x - a.x] as const;
						const p = outOfAll(tl, end, to, bodyFor, side);
						off.by = { x: p.x - to.x, y: p.y - to.y };
						return p;
					},
				};
				stop(off);
			}
		} else if (seg.kind === "path") {
			const { first: f0, last: f1, floor } = touchesOf(seg);
			const own = (t: number) => playAt(seg.pts, t - seg.t0, seg.impacts);
			if (f0 !== undefined && f1 !== undefined && seg.t0 + f0 < end) {
				stop({ t: seg.t0 + f0, p: own(seg.t0 + f0), kept: own });
				const till = Math.min(end, seg.t0 + f1);
				const p = own(till);
				stop({
					t: till,
					p,
					...(p.z < RIM_Z - NET_DEPTH + BALL_R &&
					Math.hypot(p.x - seg.pts[0]!, p.y - seg.pts[1]!) < RIM_R * 2
						? { net: true as const }
						: {}),
				});
			}
			for (const ms of floor) {
				if (seg.t0 + ms < end - 20) {
					const p = own(seg.t0 + ms);
					stop({ t: seg.t0 + ms, p: { ...p, z: BALL_R }, floor: true });
				}
			}
			const p = own(end);
			if (p.z < ON_FLOOR) {
				stop({ t: end, p: { ...p, z: BALL_R }, floor: true });
			}
		} else if (seg.kind === "bounce" && seg.free) {
			const f = seg.free;
			stop({
				t: seg.t0,
				p: { x: seg.from.x, y: seg.from.y, z: BALL_R },
				kept: (t) => {
					const { along, z } = floorRollAt(
						f,
						(Math.min(t, seg.t1) - seg.t0) / 1000,
					);
					return {
						x: seg.from.x + f.ux * along,
						y: seg.from.y + f.uy * along,
						z,
					};
				},
			});
		} else if (seg.kind === "bounce") {
			const from = stops.at(-1);
			const z =
				from && Math.abs(from.t - seg.t0) < 1 ? pointOf(from).z : seg.from.z;
			const down = hopsDown(seg, z);
			for (const [n, ms] of down.entries()) {
				const t = seg.t0 + ms;
				if (t >= end - 1) {
					break;
				}
				if (n === 0 && ms < 1 && from?.floor) {
					continue;
				}
				const last = n === down.length - 1;
				stop({
					t,
					p: () => ({ ...evalSpot(seg, ms), z: BALL_R }),
					floor: true,
					...(last ? { rolls: true as const } : {}),
				});
			}
			if (next?.kind !== "path") {
				stop({ t: end, p: () => ballOf(tl, end - 0.5, bodyFor) });
			}
		} else if (seg.at.z > ON_HIM) {
			const till = next?.t0 ?? Infinity;
			stop(officialsStop(stops, seg.t0, till, seg.at, goAt));
			if (isFree(next)) {
				stop({ t: till, p: seg.at });
			}
		} else {
			const { at } = seg;
			stop({ t: seg.t0, p: at, kept: () => at, lies: true });
		}
		if (j !== k) {
			break;
		}
	}
	// (Into the hands that take it up.)
	const next = ball[k];
	const last = stops.at(-1);
	if (next?.kind === "hold" && last && last.pid === undefined) {
		if (next.t0 - last.t < 1 && !last.kept) {
			last.pid = next.pid;
			delete last.floor;
		} else {
			stops.push({
				t: next.t0,
				p: () => ballOf(tl, next.t0, bodyFor),
				pid: next.pid,
			});
		}
	}
	const way: Way = {
		stops,
		spans: new Map(),
		first,
		last: ball[k - 1]!,
		next: ball[k],
	};
	if (kept.size >= WAYS_KEPT) {
		kept.delete(kept.keys().next().value!);
	}
	kept.set(first, way);
	return way;
};
// (Along the floor, where the director has it by then.)
const evalSpot = (seg: BounceSeg, ms: number): { x: number; y: number } => {
	const u = ms / Math.max(1, seg.t1 - seg.t0);
	const w = 1 - (1 - Math.min(1, u / 0.85)) ** 1.5;
	return {
		x: seg.from.x + (seg.to.x - seg.from.x) * w,
		y: seg.from.y + (seg.to.y - seg.from.y) * w,
	};
};

// OFF THE FLOOR, on the way from one thing to the next. Straight on the way it was
// going, a little slower for each time it touches it - skidding into a roll the first,
// rolling already after (see floorRoll.ts) - and back up with most of the speed it
// came down with: hit later or sooner than the director has it by a hair where that
// is what it takes.
const SKID_KEEP = 0.8;
const ROLL_KEEP = 0.92;
const COMES_UP: readonly [number, number] = [0.66, 0.84];
const HIT_BY = 70;
const upTo = (from: number, z: number, s: number): number =>
	(z - from) / s + 0.5 * GRAVITY * s;
const hitAt = (a: Pt3, t0: number, t: number, b: Pt3, t1: number): number => {
	const T = (t1 - t0) / 1000;
	const comes = (s: number): number => {
		const down = (a.z - BALL_R) / s + 0.5 * GRAVITY * s;
		return upTo(BALL_R, b.z, T - s) / Math.max(0.1, down);
	};
	const s0 = (t - t0) / 1000;
	const was = comes(s0);
	const want = Math.max(COMES_UP[0], Math.min(COMES_UP[1], was));
	if (want === was) {
		return t;
	}
	let best = s0;
	let off = Math.abs(was - want);
	for (let k = -14; k <= 14; k++) {
		const s = s0 + ((HIT_BY / 1000) * k) / 14;
		if (s < 0.04 || T - s < 0.04) {
			continue;
		}
		const o = Math.abs(comes(s) - want);
		if (o < off - 1e-3) {
			best = s;
			off = o;
		}
	}
	return t0 + best * 1000;
};
// (Just off it, it is as near as it can be; and in the iron or the glass by more than
// this it is through it: ms, feet.)
const OFF_IT = 40;
const THROUGH = 0.05;
const clearOfRim = (leg: Leg): boolean => {
	for (let t = leg.t0 + OFF_IT; t < leg.t1; t += SAMPLE_MS) {
		const { p } = onLeg(leg, t);
		if (p.z < RIM_UNDER) {
			return true;
		}
		if (intoRim(p) > THROUGH) {
			return false;
		}
	}
	return true;
};
const RIM_UNDER = RIM_Z - 2 * BALL_R;
// From his hands to the rim, or from it to theirs: round the iron and the glass, and
// never up through the hoop.
const ROUND_IT = 1 / 8;
const between3 = (a: Pt3, b: Pt3, w: number): Pt3 => ({
	x: a.x + (b.x - a.x) * w,
	y: a.y + (b.y - a.y) * w,
	z: a.z + (b.z - a.z) * w,
});
const aroundRim = (from: Stop, to: Stop, a: Pt3, b: Pt3): boolean => {
	const leg = { t0: from.t, t1: to.t, a, b };
	const t1 = leg.t1 - (to.pid === undefined ? OFF_IT : 0);
	for (
		let t = leg.t0 + (from.pid === undefined ? OFF_IT : 0);
		t < t1;
		t += SAMPLE_MS
	) {
		const { p, v } = onLeg(leg, t);
		if (intoRim(p) > THROUGH || upTheNet(p, v.z)) {
			return false;
		}
	}
	return true;
};
const spanOf = (way: Way, n: number): Span => {
	const had = way.spans.get(n);
	if (had) {
		return had;
	}
	const { stops } = way;
	const from = stops[n]!;
	let m = n + 1;
	while (stops[m]?.floor && m < stops.length - 1) {
		m++;
	}
	const to = stops[m]!;
	let a = pointOf(from);
	let b = pointOf(to);
	const downs = stops.slice(n + 1, m);
	if (downs.length === 0 && (from.real || to.real)) {
		// (His hands go with it, as far as that is from where they had it: see giveAt.)
		const [a0, b0] = [a, b];
		for (
			let w = ROUND_IT;
			w <= 1 && !aroundRim(from, to, a, b);
			w += ROUND_IT
		) {
			a = from.real ? between3(a0, from.real, w) : a0;
			b = to.real ? between3(b0, to.real, w) : b0;
		}
	}
	const span: Span = { from, to, legs: [] };
	const at = downs.map((s) => s.t);
	const rolls = downs.at(-1)?.rolls === true;
	if (at.length === 1 && !rolls && b.z > ON_FLOOR) {
		at[0] = hitAt(a, from.t, at[0]!, b, to.t);
	}
	// How far along by each, of all the way there.
	const far: number[] = [];
	let pace = 1;
	let all = 0;
	let was = from.t;
	for (const [k, t] of at.entries()) {
		all += (pace * (t - was)) / 1000;
		far.push(all);
		pace *= k === 0 ? SKID_KEEP : ROLL_KEEP;
		was = t;
	}
	const stopsThere = rolls && to.lies === true;
	all += (pace * (to.t - was) * (stopsThere ? 0.5 : 1)) / 1000;
	// OFF THE RIM IT GOES THE WAY THE RIM SENT IT. Straight on to where it is going would
	// take it back through the iron, or down through the hoop: it comes down on the floor
	// that much nearer where it really would, and goes on from there.
	let first = a;
	let gone = 0;
	if (at.length > 0 && from.net) {
		// (And out of the net, the way it came out of it: down on the floor where
		// it would be, and on to where it is going from there.)
		first = pointOf(downs[0]!);
		gone = far[0]!;
	} else if (at.length > 0 && a.z > RIM_UNDER) {
		const u = all > 0 ? far[0]! / all : 1;
		const straight = { x: a.x + (b.x - a.x) * u, y: a.y + (b.y - a.y) * u };
		const real = pointOf(downs[0]!);
		for (let w = 0; w <= 1; w += 0.25) {
			const q = {
				x: straight.x + (real.x - straight.x) * w,
				y: straight.y + (real.y - straight.y) * w,
				z: BALL_R,
			};
			const clear = clearOfRim({ t0: from.t, t1: at[0]!, a, b: q });
			if (w === 1 || clear) {
				if (!clear) {
					at[0] = downs[0]!.t;
				}
				if (w > 0) {
					first = q;
					gone = far[0]!;
				}
				break;
			}
		}
	}
	let p = a;
	let t = from.t;
	for (const [k, s] of at.entries()) {
		const u = all > gone ? (far[k]! - gone) / (all - gone) : 1;
		const q = {
			x: first.x + (b.x - first.x) * u,
			y: first.y + (b.y - first.y) * u,
			z: BALL_R,
		};
		span.legs.push({ t0: t, t1: s, a: p, b: q });
		p = q;
		t = s;
	}
	if (rolls) {
		span.roll = { t0: t, t1: to.t, a: p, b, stops: stopsThere };
	} else {
		span.legs.push({ t0: t, t1: to.t, a: p, b });
	}
	way.spans.set(n, span);
	return span;
};
// A MAN IN ITS WAY IS SOLID. Thrown or loose, where it would go through somebody it
// comes off him - off his hip, his back, his shoulder - and on from there: never through
// him, and never round him in the air. Where it was the furthest in him is a spot it has
// to be by then, out of him; what it does to either side - where it is on the floor, too -
// goes over with it, so that it goes straight on both sides of him, and it is looked at
// again from the start: off one man it can come to another. Looked at a moment at a
// time, ahead of when it gets there (see ballOver).
const MEN_STEP = 25;
// (Out of whoever's hands it was in, or into whoever's it comes to: ms.)
const BY_HANDS = 120;
// (Off so many of them at most. This near one it came off already, ms, it is that one
// over again, a little further out.)
const OFF_MOST = 6;
const SAME_OFF = 75;
const SAME_MAN = 700;
// (Pushed over no quicker than a ball comes off a man it brushes - so much of how fast it
// goes over the floor, or this, feet a second - and no farther than he is wide, feet.)
const OFF_V = 10;
const OFF_KEEP = 0.6;
const OFF_BY = 1.5;
type Seen = {
	t: number;
	deep: number;
	by?: { t: number; x: number; y: number; pid: number };
	// Where it came off somebody, how far over that had it - and each man at the moments
	// looked at.
	off: { t: number; x: number; y: number; pid: number }[];
	tries: number;
	// (As far over there as it can be already.)
	stuck: number[];
	men: Map<number, DrawnMan>;
	done?: true;
};
// Over by `by` at its t, less and less to either side of that as far as the next spot
// it has to be at.
const overBy = (
	span: Span,
	off: Seen["off"],
	by: NonNullable<Seen["by"]>,
): boolean => {
	let was = off.find((o) => Math.abs(o.t - by.t) < SAME_OFF);
	const at = was?.t ?? by.t;
	const before = Math.max(
		span.from.t,
		...off.filter((o) => o.t < at).map((o) => o.t),
	);
	const after = Math.min(
		span.to.t,
		...off.filter((o) => o.t > at).map((o) => o.t),
	);
	const { p, v } = onSpan(span, at);
	if (!was) {
		const i = span.legs.findIndex((l) => at < l.t1);
		const leg = span.legs[i]!;
		span.legs.splice(i, 1, { ...leg, t1: at, b: p }, { ...leg, t0: at, a: p });
		was = { t: at, x: 0, y: 0, pid: by.pid };
		off.push(was);
	}
	const to = { x: was.x + by.x, y: was.y + by.y };
	const most = Math.min(
		OFF_BY,
		(Math.max(OFF_V, OFF_KEEP * Math.hypot(v.x, v.y)) *
			Math.min(at - before, after - at)) /
			1000,
	);
	const k = Math.min(1, most / Math.max(1e-6, Math.hypot(to.x, to.y)));
	const dx = to.x * k - was.x;
	const dy = to.y * k - was.y;
	was.x += dx;
	was.y += dy;
	const over = (p: Pt3, t: number): Pt3 => {
		const w =
			t <= at
				? (t - before) / Math.max(1, at - before)
				: (after - t) / Math.max(1, after - at);
		return w <= 0 ? p : { x: p.x + dx * w, y: p.y + dy * w, z: p.z };
	};
	span.legs = span.legs.map((l) => ({
		...l,
		a: over(l.a, l.t0),
		b: over(l.b, l.t1),
	}));
	if (span.roll) {
		span.roll = { ...span.roll, a: over(span.roll.a, span.roll.t0) };
	}
	return k >= 1;
};
// (Round the iron and the glass on its way, all of it that is a throw or a bounce.)
const clearOfIron = ({ from, to, legs }: Span): boolean => {
	const t0 = from.t + (from.pid === undefined ? OFF_IT : 0);
	const t1 = to.t - (to.pid === undefined ? OFF_IT : 0);
	return legs.every((leg) => {
		for (
			let t = Math.max(t0, leg.t0);
			t < Math.min(t1, leg.t1);
			t += SAMPLE_MS
		) {
			const { p, v } = onLeg(leg, t);
			if (intoRim(p) > THROUGH || upTheNet(p, v.z)) {
				return false;
			}
		}
		return true;
	});
};
// (Off him it goes round the iron still: to the other side of him if it would be in it
// this side, and on past him as it was if it would be both ways.)
const offHim = (
	span: Span,
	off: Seen["off"],
	by: NonNullable<Seen["by"]>,
	him: DrawnMan,
): boolean => {
	const { roll } = span;
	const legs = [...span.legs];
	const was = off.map((o) => ({ ...o }));
	const back = () => {
		span.legs = [...legs];
		span.roll = roll;
		off.splice(0, off.length, ...was.map((o) => ({ ...o })));
	};
	const round = clearOfIron(span);
	const { p } = onSpan(span, by.t);
	const there = overBy(span, off, by);
	if (!round || clearOfIron(span)) {
		return there;
	}
	back();
	const other = outAlong(p, [him], [-by.x, -by.y]);
	const past = overBy(span, off, { ...by, ...other });
	if (clearOfIron(span)) {
		return past;
	}
	back();
	return false;
};
const manKey = (span: Span, pid: number, t: number): number =>
	pid * 1e6 + Math.round((t - span.from.t) / MEN_STEP);
// How far along `way` p is out of them all, feet (over the floor).
const outAlong = (
	p: Pt3,
	men: readonly DrawnMan[],
	[x, y]: readonly [number, number],
): { x: number; y: number } => {
	const long = Math.hypot(x, y) || 1;
	let by = { x: 0, y: 0 };
	for (let far = 0; far <= OFF_BY; far += 0.1) {
		by = { x: (x * far) / long, y: (y * far) / long };
		const at = { x: p.x + by.x, y: p.y + by.y, z: p.z };
		if (!men.some((him) => outOfDrawn(at, him))) {
			break;
		}
	}
	return by;
};
// Out of whoever it is in at t: the shortest way, or to one side or the other.
const outOfAll = (
	tl: CourtTimeline,
	t: number,
	p: Pt3,
	bodyFor: BodyFor,
	side?: readonly [number, number],
): Pt3 => {
	const men = inReachOf(tl, t, p).map((pid) => {
		lookAt(tl, pid, t);
		return drawnMan(tl, pid, t, bodyFor(pid));
	});
	if (side && Math.hypot(...side) > 1) {
		const one = outAlong(p, men, side);
		const two = outAlong(p, men, [-side[0], -side[1]]);
		const by = Math.hypot(one.x, one.y) <= Math.hypot(two.x, two.y) ? one : two;
		return { x: p.x + by.x, y: p.y + by.y, z: p.z };
	}
	let at = p;
	for (const him of men) {
		const by = outOfDrawn(at, him);
		if (by) {
			at = { x: at.x + by.x, y: at.y + by.y, z: at.z };
		}
	}
	return at;
};
const offMen = (
	tl: CourtTimeline,
	span: Span,
	steps: number,
	bodyFor: BodyFor,
): void => {
	const seen: Seen = (span.seen ??= {
		t: span.from.t,
		deep: IN_BY,
		off: [],
		tries: 0,
		stuck: [],
		men: new Map(),
	});
	const { from, to } = span;
	const end = span.legs.at(-1)?.t1 ?? from.t;
	for (let n = 0; n < steps && !seen.done; n++) {
		const t = seen.t + MEN_STEP;
		if (t < end) {
			const { p } = onSpan(span, t);
			if (p.z < HEADS) {
				for (const pid of inReachOf(tl, t, p)) {
					if (
						(pid === from.pid && t < from.t + BY_HANDS) ||
						(pid === to.pid && t > to.t - BY_HANDS)
					) {
						continue;
					}
					const key = manKey(span, pid, t);
					let him = seen.men.get(key);
					if (!him) {
						lookAt(tl, pid, t);
						him = drawnMan(tl, pid, t, bodyFor(pid));
						seen.men.set(key, him);
					}
					const by = outOfDrawn(p, him);
					const deep = by ? Math.hypot(by.x, by.y) : 0;
					if (
						by &&
						deep > seen.deep &&
						!seen.stuck.some((o) => Math.abs(o - t) < SAME_OFF)
					) {
						seen.deep = deep;
						seen.by = { t, pid, ...by };
					}
				}
			}
			seen.t = t;
			continue;
		}
		// (All the way along it: off him where it was the furthest in.)
		if (!seen.by || seen.tries >= OFF_MOST) {
			seen.done = true;
			seen.men.clear();
			return;
		}
		// (Off the one man twice it keeps to the one side of him.)
		const { by } = seen;
		const near = (t: number) => Math.abs(t - by.t) < SAME_MAN;
		const was =
			seen.off.find((o) => o.pid === by.pid && near(o.t)) ??
			[from, to].find((o) => o.by && near(o.t))?.by;
		const him = seen.men.get(manKey(span, by.pid, by.t))!;
		if (was && was.x * by.x + was.y * by.y < 0) {
			Object.assign(by, outAlong(onSpan(span, by.t).p, [him], [was.x, was.y]));
		}
		if (!offHim(span, seen.off, by, him)) {
			seen.stuck.push(by.t);
		}
		seen.tries++;
		seen.t = from.t;
		seen.deep = IN_BY;
		delete seen.by;
	}
};
const HEADS = 9;
const stopBefore = (way: Way, t: number): number => {
	let n = 0;
	while (n + 1 < way.stops.length && way.stops[n + 1]!.t <= t) {
		n++;
	}
	while (n > 0 && way.stops[n]!.floor) {
		n--;
	}
	return n;
};
const onSpan = (span: Span, t: number): Going => {
	const r = span.roll;
	if (r && t >= r.t0) {
		const T = Math.max(1e-3, (r.t1 - r.t0) / 1000);
		const u = Math.max(0, Math.min(1, (t - r.t0) / 1000 / T));
		const w = r.stops ? 1 - (1 - u) ** 2 : u;
		const v = (r.stops ? 2 * (1 - u) : 1) / T;
		return {
			p: {
				x: r.a.x + (r.b.x - r.a.x) * w,
				y: r.a.y + (r.b.y - r.a.y) * w,
				z: r.a.z + (r.b.z - r.a.z) * u,
			},
			v: { x: (r.b.x - r.a.x) * v, y: (r.b.y - r.a.y) * v, z: 0 },
		};
	}
	const leg = span.legs.find((l) => t < l.t1) ?? span.legs.at(-1)!;
	return onLeg(leg, t);
};
const KEPT_DT = 4;
const onWay = (
	tl: CourtTimeline,
	way: Way,
	t: number,
	bodyFor: BodyFor,
): Going | undefined => {
	const over = handOver(tl, way.first, bodyFor);
	if (over) {
		return onHandOver(tl, over, t, bodyFor);
	}
	const n = stopBefore(way, t);
	const s = way.stops[n];
	if (!s) {
		return undefined;
	}
	const { kept } = s;
	if (kept) {
		const p = kept(t);
		const q = kept(t - KEPT_DT);
		const k = 1000 / KEPT_DT;
		return {
			p,
			v: { x: (p.x - q.x) * k, y: (p.y - q.y) * k, z: (p.z - q.z) * k },
		};
	}
	if (n + 1 >= way.stops.length) {
		return undefined;
	}
	const span = spanOf(way, n);
	offMen(tl, span, Infinity, bodyFor);
	return onSpan(span, t);
};

// HIS DRIBBLE, from his hand to the floor and back up to it. Straight down and
// straight back up, whatever his legs do meanwhile: he puts it down where it is clear
// of them. Off the floor it goes on much the way it came - his hand can put enough
// spin on it to kick it so much, no more.
const KICK = 3.5;
// (With his legs in the way of it, as much more as it takes to be round them, up to so
// much: the moments of it looked at, and the spots. Behind his back he throws it down
// and in behind him, and it comes out to his other hand: more, all the floor can give a
// ball that hard down.)
const KICK_MOST = 8;
const KICK_BEHIND = 12;
const LEG_LOOKS = 10;
const SPOTS: readonly (readonly [number, number])[] = [
	0.25, 0.5, 0.8, 1.15,
].flatMap((r) =>
	Array.from({ length: 12 }, (_, i) => {
		const a = (i * Math.PI) / 6;
		return [r * Math.cos(a), r * Math.sin(a)] as const;
	}),
);
// (How far p is into the nearest of them, feet.)
const inLegs = (p: Pt3, legs: ReturnType<typeof ownLegs>): number => {
	let most = 0;
	for (const [a, b, thick] of legs) {
		const d = { x: b.x - a.x, y: b.y - a.y, z: b.z - a.z };
		const w = { x: p.x - a.x, y: p.y - a.y, z: p.z - a.z };
		const long = d.x * d.x + d.y * d.y + d.z * d.z;
		const u = Math.max(
			0,
			Math.min(1, (w.x * d.x + w.y * d.y + w.z * d.z) / (long || 1)),
		);
		const far = Math.hypot(w.x - d.x * u, w.y - d.y * u, w.z - d.z * u);
		most = Math.max(most, thick + BALL_R - far);
	}
	return most;
};
type Bounce = { times: BounceTimes; legs: [Leg, Leg] };
const bounces = new WeakMap<CourtTimeline, Map<number, Bounce>>();
const BOUNCES_KEPT = 24;
const INSIDE = 0.3;
// THE BOUNCE HE IS IN AT t, his dribble or the end of it. Taken up into both hands as it
// comes back up off the floor, it comes up to them - not caught hold of in the air
// before they are there; as it goes down, it never left the one that had it. (`off` no
// sooner than `on`: in his hands all along.)
const TAKES_MS = [130, 220] as const;
const NOT_DOWN_MS = 60;
const bounceAt = (
	tl: CourtTimeline,
	i: number,
	t: number,
): BounceTimes | undefined => {
	const { ball } = tl;
	const seg = ball[i];
	if (seg?.kind !== "hold") {
		return undefined;
	}
	let b: BounceTimes;
	if (seg.style === "hold") {
		let k = i;
		while (holds(ball[k - 1], seg.pid) && t - ball[k]!.t0 < TAKES_MS[1]) {
			k--;
		}
		if (t - ball[k]!.t0 > TAKES_MS[1] || !dribbled(ball[k - 1], seg.pid)) {
			return undefined;
		}
		b = bounceTimes(tl, k - 1, ball[k]!.t0 - 0.6)!;
	} else {
		b = bounceTimes(tl, i, t)!;
	}
	const { floor, on, over } = b;
	const off = startsAt(ball, i, b);
	const cut = cutOffAt(tl, i, b);
	if (over >= on && cut >= on) {
		return off === b.off ? b : { ...b, off };
	}
	const takes =
		cut < over
			? cut
			: over > floor
				? Math.min(on, over + TAKES_MS[0])
				: over > floor - NOT_DOWN_MS
					? Math.min(on, over + TAKES_MS[1])
					: off;
	// (And thrown on, he has it in them by then - with no time for it to come up to
	// them, he never put it down: it jumped up off the floor into the pass.)
	const goes = letGoBy(ball, i, seg.pid);
	const has = Math.min(takes, goes);
	const kept = has < floor + (goes < takes ? TAKES_MS[0] : NOT_DOWN_MS);
	return {
		...b,
		off: kept ? Math.min(off, cut) : off,
		on: kept ? Math.min(off, cut) : has,
		over: Math.min(over, cut),
	};
};
// (When it goes from the man who has it in piece i to anything else.)
const letGoBy = (ball: readonly BallSeg[], i: number, pid: number): number => {
	let k = i;
	while (ball[k]?.kind === "hold" && (ball[k] as { pid: number }).pid === pid) {
		k++;
	}
	return ball[k]?.t0 ?? Infinity;
};
// (Straight into another move with it, back in his hand for that whatever this bounce
// of it was at: when. Mostly it is on into that one as it comes up into his hand.)
const SAME_MS = 20;
const cutOffAt = (
	tl: CourtTimeline,
	i: number,
	{ pid, top, floor, on }: BounceTimes,
): number => {
	const next = tl.ball[i + 1];
	if (!next || next.t0 >= on || !dribbled(next, pid)) {
		return Infinity;
	}
	const b = bounceTimes(tl, i + 1, next.t0 + 0.01);
	return b &&
		Math.max(Math.abs(b.floor - floor), Math.abs(b.top - top)) > SAME_MS
		? next.t0
		: Infinity;
};
// (Just come to him, he has it so long before he puts it down - if that leaves it long
// enough to the floor: ms.)
const HAS_FIRST = 0;
const DOWN_LEAST = 130;
const startsAt = (
	ball: readonly BallSeg[],
	i: number,
	{ pid, off, floor }: BounceTimes,
): number => {
	let k = i;
	while (k > 0 && ball[k]!.t0 > off - HAS_FIRST) {
		const prev = ball[k - 1]!;
		if (isFree(prev)) {
			const t = Math.min(ball[k]!.t0 + HAS_FIRST, floor - DOWN_LEAST);
			return Math.max(off, t);
		}
		if (prev.pid !== pid) {
			break;
		}
		k--;
	}
	return off;
};
// (Off his dribble into both hands: the piece he took it up in, with him still at that
// at t.)
export const tookUpAt = (
	tl: CourtTimeline,
	t: number,
	pid: number,
): BallSeg | undefined => {
	const { ball } = tl;
	let k = ballIndexAt(tl, t);
	if (!holds(ball[k], pid)) {
		return undefined;
	}
	while (holds(ball[k - 1], pid)) {
		k--;
	}
	return dribbled(ball[k - 1], pid) ? ball[k] : undefined;
};
const dribbled = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.style !== "hold" && s.pid === pid;
const holds = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.style === "hold" && s.pid === pid;
// (The one being worked out, as far as it has got: left off a piece of it at a time -
// see asksFor -, it isn't begun again.)
type SoFar = {
	times: BounceTimes;
	spots: Pt3[];
	looks: { t: number; his: ReturnType<typeof ownLegs> }[];
};
const begun = new WeakMap<CourtTimeline, SoFar>();
const soFar = (tl: CourtTimeline, times: BounceTimes): SoFar => {
	const had = begun.get(tl);
	if (
		had?.times.floor === times.floor &&
		had.times.pid === times.pid &&
		had.times.off === times.off &&
		had.times.on === times.on
	) {
		return had;
	}
	const out: SoFar = { times, spots: [], looks: [] };
	begun.set(tl, out);
	return out;
};
const bounceBy = (
	tl: CourtTimeline,
	times: BounceTimes,
	bodyFor: BodyFor,
): Bounce => {
	let kept = bounces.get(tl);
	if (!kept) {
		kept = new Map();
		bounces.set(tl, kept);
	}
	const had = kept.get(times.floor);
	if (
		had?.times.pid === times.pid &&
		had.times.off === times.off &&
		had.times.on === times.on
	) {
		return had;
	}
	const { off, floor, on } = times;
	const so = soFar(tl, times);
	const spot = (i: number, t: number): Pt3 => {
		if (!so.spots[i]) {
			const { x, y, z } = ballOf(tl, t, bodyFor);
			so.spots[i] = { x, y, z };
		}
		return so.spots[i];
	};
	// (Just before, as his hands have it last: see ownAt.)
	const has = spot(0, off - INSIDE);
	const a = {
		...has,
		z: Math.min(has.z, downInTime((floor - off) / 1000)),
	};
	const b = spot(1, Math.min(floor, times.over));
	const c = spot(2, on);
	const T1 = (floor - off) / 1000;
	const T2 = (on - floor) / 1000;
	// (Where it would come down going straight on, and how far off that it may.)
	const u = T1 / (T1 + T2);
	const x = a.x + (c.x - a.x) * u;
	const y = a.y + (c.y - a.y) * u;
	const dx = b.x - x;
	const dy = b.y - y;
	const far = Math.hypot(dx, dy);
	const behind = times.move === "back" && times.across;
	const most = (behind ? KICK_BEHIND : KICK) / (1 / T1 + 1 / T2);
	const k = far > most ? most / far : 1;
	const over = (bx: number, by: number): [Leg, Leg] => {
		const at = { x: bx, y: by, z: BALL_R };
		return [
			{ t0: off, t1: floor, a, b: at },
			{ t0: floor, t1: on, a: at, b: c },
		];
	};
	let legs = over(x + dx * k, y + dy * k);
	// (Down clear of his own legs, and back up clear of them: the nearest spot that is.)
	const { looks } = so;
	while (looks.length < LEG_LOOKS) {
		const t = off + ((on - off) * (looks.length + 0.5)) / LEG_LOOKS;
		himAt(tl, times.pid, t, true);
		looks.push({ t, his: ownLegs(tl, times.pid, t, bodyFor(times.pid)) });
	}
	const into = (way: [Leg, Leg]): number => {
		let sum = 0;
		for (const { t, his } of looks) {
			const by = inLegs(onLeg(way[t < floor ? 0 : 1], t).p, his) - IN_BY;
			sum += by > 0 ? by * by : 0;
		}
		return sum;
	};
	let least = into(legs);
	if (least > 0) {
		const { b: was } = legs[0];
		for (const [sx, sy] of SPOTS) {
			const [bx, by] = [was.x + sx, was.y + sy];
			const kick = Math.hypot(bx - x, by - y) * (1 / T1 + 1 / T2);
			if (kick > (behind ? KICK_BEHIND : KICK_MOST)) {
				continue;
			}
			const way = over(bx, by);
			const cost = into(way) + (Math.hypot(sx, sy) * 0.01 + kick * 0.001);
			if (cost < least) {
				least = cost;
				legs = way;
			}
		}
	}
	const out: Bounce = { times, legs };
	if (kept.size >= BOUNCES_KEPT) {
		kept.delete(kept.keys().next().value!);
	}
	kept.set(floor, out);
	begun.delete(tl);
	return out;
};
const onBounce = ({ legs, times }: Bounce, t: number): Going =>
	onLeg(legs[t < times.floor ? 0 : 1], t);

// IN SOMEBODY'S HANDS, from when they take it till they let it go: how it goes as it
// comes into them, and as it leaves them. (None: that is where the game begins, or as
// far as it is worked out yet - or another man's hands take it straight from his.)
type Turn = { t: number; at: Going };
// DOWN IN TIME TO BOUNCE IT. His hands have the ball low enough, soon enough, to put it
// on the floor when it is down: pushed down and let go of about his hip, no harder than
// a man bounces it, and brought down to there first from wherever he had it - a rebound
// over his head, a pass caught up by his face. (How high it can be at the most, so long
// before the floor, s. Kept up there till his dribble began, it went from over his head
// to the floor in a tenth of a second, 90 ft/s: staged games, 2027-01-01.)
const DOWN_FAST = 24;
const LOWERS = 11;
const PUSHED = [0.12, 0.26] as const;
const LET_GO_HIGH =
	BALL_R + DOWN_FAST * PUSHED[0] - 0.5 * GRAVITY * PUSHED[0] ** 2;
const LET_GO_FAST = DOWN_FAST - GRAVITY * PUSHED[0];
const downInTime = (s: number): number => {
	if (s < PUSHED[0]) {
		const x = Math.max(0, s);
		return BALL_R + DOWN_FAST * x - 0.5 * GRAVITY * x * x;
	}
	const long = PUSHED[1] - PUSHED[0];
	const x = Math.min(long, s - PUSHED[0]);
	return (
		LET_GO_HIGH +
		LET_GO_FAST * x -
		((LET_GO_FAST - LOWERS) * x * x) / (2 * long) +
		LOWERS * Math.max(0, s - PUSHED[1])
	);
};
// (Him as he is then, kept a while: see clearedBy.)
type Own = { p: Pt3; st?: PlayerState };
type Spell = {
	pid: number;
	t0: number;
	t1: number;
	came?: () => Turn | undefined;
	goes?: () => Turn | undefined;
	// (Put down on the floor next, when it is there.)
	floor?: number;
	// (Thrown down through the ring as it goes: see ownAt.)
	slams?: true;
	// (And how high from, once it is asked for.)
	goesAt?: number;
	// Where his move has it, a step at a time (see STEP), as it is asked for.
	step: number;
	own: Map<number, Own>;
	// (His as the director has it.)
	his: number;
	// How far off that it is at either end, and going how much off it: so, and out of
	// his own body, by each step.
	// (`in`, `out`: worked out - null, nothing to give with there.)
	in?: Off | null;
	out?: Off | null;
	take?: Give;
	send?: Give;
	// (How much his arms are a filmed man's as he takes it, and as he sends it: see
	// IN HIS FINGERS.)
	took?: number;
	sent?: number;
	clear: Map<number, Pt3 | null>;
};
const wayTurn = (
	tl: CourtTimeline,
	i: number,
	t: number,
	bodyFor: BodyFor,
	leaves: boolean,
): Turn | undefined => {
	const at = onWay(tl, wayOf(tl, i, bodyFor), leaves ? t : t - 0.01, bodyFor);
	return at && { t, at };
};
// (A bounce or a piece at a time: no more of them than this, a man on his dribble
// letting go of it every time, sooner or later.)
const LOOKS = 60;
const goesNext = (
	tl: CourtTimeline,
	i: number,
	pid: number,
	t: number,
	bodyFor: BodyFor,
): { t: number; turn?: Spell["goes"]; floor?: number } => {
	const { ball } = tl;
	let at = t;
	let j = i;
	for (let n = 0; j < ball.length && n < LOOKS; n++) {
		const seg = ball[j]!;
		if (dribbled(seg, pid)) {
			const from = Math.max(at, seg.t0 + 0.01);
			const b = bounceAt(tl, j, from)!;
			if (from < b.off && b.off < b.on) {
				return {
					t: b.off,
					floor: b.floor,
					turn: () => ({
						t: b.off,
						at: onLeg(bounceBy(tl, b, bodyFor).legs[0], b.off),
					}),
				};
			}
			// (On to the next bounce of it, or out of it.)
			const till = ball[j + 1]?.t0 ?? Infinity;
			at = Math.max(from, Math.min(b.next, b.over, till)) + 0.6;
			j = Math.max(j, ballIndexAt(tl, at));
			continue;
		}
		if (seg.kind === "hold") {
			if (seg.pid !== pid) {
				return { t: seg.t0 };
			}
			j++;
			continue;
		}
		if (toMan(seg) === pid && at >= caughtAt(tl, j, bodyFor)) {
			j++;
			at = Math.max(at, ball[j]?.t0 ?? at);
			continue;
		}
		const goes = j;
		return {
			t: seg.t0,
			turn: () => wayTurn(tl, goes, seg.t0, bodyFor, true),
		};
	}
	return { t: Math.max(tl.end, t) };
};
const cameLast = (
	tl: CourtTimeline,
	i: number,
	pid: number,
	t: number,
	bodyFor: BodyFor,
): { t: number; turn?: Spell["came"] } => {
	const { ball } = tl;
	let at = t;
	let j = i;
	for (let n = 0; n < LOOKS; n++) {
		const seg = ball[j]!;
		if (dribbled(seg, pid)) {
			const b = bounceAt(tl, j, at)!;
			if (at >= b.off && b.on > b.off) {
				return {
					t: b.on,
					turn: () => ({
						t: b.on,
						at: onBounce(bounceBy(tl, b, bodyFor), b.on),
					}),
				};
			}
			at = b.top - 0.6;
			if (at < seg.t0) {
				at = seg.t0 - 0.6;
			}
			if (at < ball[0]!.t0) {
				return { t: seg.t0 };
			}
			j = ballIndexAt(tl, at);
			continue;
		}
		if (seg.kind === "hold") {
			const prev = ball[j - 1];
			if (seg.pid !== pid) {
				return { t: ball[j + 1]!.t0 };
			}
			if (!prev) {
				return { t: seg.t0 };
			}
			if (isFree(prev) && toMan(prev) === undefined) {
				const from = j - 1;
				return {
					t: seg.t0,
					turn: () => wayTurn(tl, from, seg.t0, bodyFor, false),
				};
			}
			at = seg.t0 - 0.6;
			j--;
			continue;
		}
		if (toMan(seg) === pid) {
			const has = caughtAt(tl, j, bodyFor);
			const from = j;
			return { t: has, turn: () => wayTurn(tl, from, has, bodyFor, true) };
		}
		return { t: ball[j + 1]?.t0 ?? t };
	}
	return { t: at };
};
// HE REACHES OUT TO MEET A PASS: his hands on it so far before where he has it, and in
// with it to there, the harder it comes the farther (ms, and feet at the most).
const MEETS_MS = 13;
const MEETS_MOST = 0.45;
const TOUCH_MS = 30;
const caught = new WeakMap<BallSeg, number>();
const caughtAt = (tl: CourtTimeline, i: number, bodyFor: BodyFor): number => {
	const seg = tl.ball[i] as FlySeg;
	const had = caught.get(seg);
	if (had !== undefined) {
		return had;
	}
	const next = tl.ball[i + 1];
	if (
		(isFree(next) && next.t0 - seg.t1 < TOUCH_MS) ||
		handOver(tl, seg, bodyFor)
	) {
		// (Off his hand, no more - or put in his hands.)
		caught.set(seg, seg.t1);
		return seg.t1;
	}
	const { v } = onWay(tl, wayOf(tl, i, bodyFor), seg.t1 - 0.01, bodyFor) ?? {
		v: { x: 0, y: 0, z: 0 },
	};
	const fast = Math.hypot(v.x, v.y, v.z);
	const at = Math.max(
		(seg.t0 + seg.t1) / 2,
		seg.t1 -
			Math.min(MEETS_MS, (MEETS_MOST * 1000) / Math.max(1, fast)) *
				Math.min(1, fast / 12),
	);
	caught.set(seg, at);
	return at;
};
const spells = new WeakMap<CourtTimeline, Spell[]>();
const SPELLS_KEPT = 6;
const spellAt = (
	tl: CourtTimeline,
	i: number,
	pid: number,
	t: number,
	bodyFor: BodyFor,
): Spell => {
	let kept = spells.get(tl);
	if (!kept) {
		kept = [];
		spells.set(tl, kept);
	}
	const had = kept.find((s) => s.pid === pid && t >= s.t0 && t < s.t1);
	if (had?.goes) {
		return had;
	}
	// (In the shot of the picture t is in: cut to, he has had it all along. It comes
	// to him from nothing the cut left behind, nor goes to anything after the next
	// one - it flew in off the last clip's floor, across the building, at the start
	// of every clip of a reel. See withinShot.ts.)
	const cut = shotSince(tl.cuts, t);
	const next = tl.cuts.find((c) => c > t) ?? Infinity;
	let came = cameLast(tl, i, pid, t, bodyFor);
	if (came.t <= cut) {
		came = { t: cut };
	}
	let goes = goesNext(tl, i, pid, t, bodyFor);
	if (goes.t >= next) {
		goes = { t: next };
	}
	if (had && had.t0 === came.t && had.t1 === goes.t) {
		return had;
	}
	const long = Math.max(1, goes.t - came.t);
	const seg = tl.ball[ballIndexAt(tl, came.t)]!;
	const spell: Spell = {
		pid,
		his: toMan(seg) === pid ? (seg as { t1: number }).t1 : came.t,
		t0: came.t,
		t1: goes.t,
		came: came.turn,
		goes: goes.turn,
		floor: goes.floor,
		...(slams(tl.ball[ballIndexAt(tl, goes.t)])
			? { slams: true as const }
			: {}),
		step: long / Math.max(1, Math.round(long / STEP)),
		own: new Map(),
		clear: new Map(),
	};
	kept.push(spell);
	if (kept.length > SPELLS_KEPT) {
		kept.shift();
	}
	return spell;
};
const heldOrFree = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): Going | Spell | undefined => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (!seg) {
		return undefined;
	}
	let pid: number;
	if (seg.kind === "hold") {
		({ pid } = seg);
		const b = bounceAt(tl, i, t);
		if (b && b.off < b.on && t >= b.off && t < b.on) {
			return onBounce(bounceBy(tl, b, bodyFor), t);
		}
	} else {
		const to = toMan(seg);
		if (to === undefined || t < caughtAt(tl, i, bodyFor)) {
			return onWay(tl, wayOf(tl, i, bodyFor), t, bodyFor);
		}
		pid = to;
	}
	return spellAt(tl, i, pid, t, bodyFor);
};

// HE CARRIES IT, IT DOESN'T DART ABOUT IN HIS HANDS. A pound and a third of ball in
// two hands goes over from the one move to the next as an arm swings: where his moves
// have it, a step at a time, evened out over the ones either side - at either end of
// the time he has it, just where they have it then.
const STEP = 100 / 3;
const EVEN = [6 / 16, 4 / 16, 1 / 16];
const OWN_KEPT = 96;
const HIM_KEPT = 12;
const add3 = (out: Pt3, p: Pt3, w: number) => {
	out.x += p.x * w;
	out.y += p.y * w;
	out.z += p.z * w;
};
// (A ball there, out of his own head, trunk and legs.)
const outOfHim = (st: PlayerState, body: Body, p: Pt3): Pt3 | undefined => {
	const out = ballClear(st, body, toBody(st, p));
	if (!out) {
		return undefined;
	}
	const by = bodyPoint({ ...st, x: 0, y: 0, z: 0 }, out);
	add3(p, by, 1);
	return by;
};
// UP OVER THE RIM WITH IT. A man moving by himself has his arm near where it is to be as
// he throws it down, not on it: a foot low, it came up through the net. The game sends
// him up where the ball goes round the front of the iron and over it, and that is the way
// it goes: there by so long before, over so long (ms).
const OVER_BY = 170;
const OVER_MS = 260;
const throwsDown = (s: Spell, t: number): number =>
	smooth01(1 - (s.t1 - t - OVER_BY) / OVER_MS);
// (And out round the iron till it is over it, this far over the ring at the most, ft:
// iron stops a ball in a man's hand as it does any other.)
const OVER_IT = 0.8;
const roundIron = (p: Pt3): boolean => {
	const X = ringX(p.x);
	const Y = COURT_H / 2;
	const up = (p.z - RIM_Z) / OVER_IT;
	const r = Math.hypot(p.x - X, p.y - Y) || 1e-9;
	const clear =
		(RING + TOUCH) *
		(up <= 0
			? smooth01((p.z - RIM_UNDER + 1) / 1.2)
			: Math.sqrt(Math.max(0, 1 - up * up)));
	if (r >= clear) {
		return false;
	}
	p.x = X + ((p.x - X) * clear) / r;
	p.y = Y + ((p.y - Y) * clear) / r;
	return true;
};
// (And over it, the last of the way: his arm that much straighter as it gets there, the
// ball up over the iron - as high as he throws it down from, no higher than this over the
// ring - by the time it is so far in toward the middle of it, feet. Up there already
// within so much of it: lower than that, it is still out in front.)
const CLEARS = TOUCH + 0.03;
const CLEARS_BY = [RING + TOUCH + 0.4, RING + TOUCH - 0.3] as const;
const CLEARS_FROM = 1.7;
const overIron = (p: Pt3, goes: number, w: number): void => {
	const r = Math.hypot(p.x - ringX(p.x), p.y - COURT_H / 2);
	const near = smooth01((CLEARS_BY[0] - r) / (CLEARS_BY[0] - CLEARS_BY[1]));
	const short = Math.min(CLEARS, goes - RIM_Z) - (p.z - RIM_Z);
	if (near > 0 && short > 0) {
		p.z +=
			w * short * near * smooth01((CLEARS_FROM - short) / (CLEARS_FROM * 0.7));
	}
};
const ownAt = (
	tl: CourtTimeline,
	s: Spell,
	k: number,
	bodyFor: BodyFor,
): Pt3 => {
	const had = s.own.get(k);
	if (had) {
		return had.p;
	}
	// (Just inside them at either end: his, not the piece's before or after.)
	const t = Math.max(
		s.his + INSIDE,
		Math.min(s.t1 - INSIDE, s.t0 + k * s.step),
	);
	const { x, y, z } = ballOf(tl, t, bodyFor);
	const p = { x, y, z };
	const over = s.slams ? throwsDown(s, t) : 0;
	if (over > 0) {
		const his = ballOfGame(tl, s.pid, t);
		p.x += (his.x - x) * over;
		p.y += (his.y - y) * over;
		p.z += (his.z - z) * over;
	}
	// (Taking it up, on its way into both hands: round him, not through him.
	// Holding it, his hands have it out of him already - see holdOf.)
	const st = evalPlayer(tl, s.pid, t);
	if (!st.holding && st.dribble === undefined) {
		outOfHim(withBody(st, bodyFor(s.pid)), bodyFor(s.pid), p);
	}
	if (s.floor !== undefined) {
		p.z = Math.min(p.z, downInTime((s.floor - t) / 1000));
	}
	// (He catches it and throws it himself, arms and all, as those real men do: see
	// mover/men.ts passesHimself.)
	const himself =
		st.dribble === undefined
			? (st.moved?.holds ?? 0)
			: dribblesHimself(tl, s.pid, t);
	if (k === 0) {
		s.took = Math.max(st.goes?.pass?.w ?? 0, himself);
	}
	if (k === Math.round((s.t1 - s.t0) / s.step)) {
		s.sent = Math.max(
			himself,
			st.goes?.pass?.w ?? 0,
			st.goes?.shot?.w ?? 0,
			isJumperAnim(st.anim) ? 1 : 0,
		);
	}
	s.own.set(k, { p, st });
	const past = s.own.get(k - HIM_KEPT);
	if (past) {
		past.st = undefined;
	}
	if (s.own.size > OWN_KEPT) {
		s.own.delete(s.own.keys().next().value!);
	}
	return p;
};
const evened = (
	tl: CourtTimeline,
	s: Spell,
	k: number,
	bodyFor: BodyFor,
): Pt3 => {
	const last = Math.round((s.t1 - s.t0) / s.step);
	const out = { x: 0, y: 0, z: 0 };
	// (Past either end, on as it was coming up to it.)
	const from = (j: number, w: number): void => {
		const end = j < 0 ? 0 : j > last ? last : -1;
		if (end < 0) {
			add3(out, ownAt(tl, s, j, bodyFor), w);
			return;
		}
		const back = Math.max(0, Math.min(last, 2 * end - j));
		add3(out, ownAt(tl, s, end, bodyFor), 2 * w);
		add3(out, ownAt(tl, s, back, bodyFor), -w);
	};
	for (const [j, w] of EVEN.entries()) {
		from(k + j, w);
		if (j > 0) {
			from(k - j, w);
		}
	}
	return out;
};
const splineAt = (u: number): [number, number, number, number] => {
	const l = 1 - u;
	return [
		(l * l * l) / 6,
		(3 * u * u * u - 6 * u * u + 4) / 6,
		(3 * l * l * l - 6 * l * l + 4) / 6,
		(u * u * u) / 6,
	];
};
const carriedAt = (
	tl: CourtTimeline,
	s: Spell,
	t: number,
	bodyFor: BodyFor,
): Going => {
	const at = Math.max(0, (t - s.t0) / s.step);
	const k = Math.floor(at);
	const u = at - k;
	const l = 1 - u;
	const p = { x: 0, y: 0, z: 0 };
	const v = { x: 0, y: 0, z: 0 };
	const by = 1000 / s.step;
	const w = splineAt(u);
	const d = [
		(-l * l) / 2,
		(3 * u * u - 4 * u) / 2,
		(4 * l - 3 * l * l) / 2,
		(u * u) / 2,
	];
	for (let j = 0; j < 4; j++) {
		const q = evened(tl, s, k - 1 + j, bodyFor);
		add3(p, q, w[j]!);
		add3(v, q, d[j]! * by);
	}
	return { p, v };
};

// HOW HIS HANDS TAKE IT AND SEND IT. The moment it comes into his hands it is going as
// it did in the air, and the moment it leaves them as it will. So by as much as his
// move's hands do not go that way themselves, they give with it and come back to where
// his move has them, or draw it back first and push it out: the softest way there is
// that keeps to his move (the least pull on it for how far off it takes it), from the
// one straight into the other where he has it no longer. No farther off than this,
// feet: taking it, sending it.
const GIVES = 1.1;
const SENDS = 1.4;
// (And no slower back than this: how quickly it dies away, a second.)
const SETTLES = [9, 24] as const;
// (The farthest off it gets, for how fast it comes over how quickly that dies away.)
const FARTHEST = Math.exp(-Math.PI / 4) * Math.SQRT1_2;
type Off = { p: Pt3; v: Pt3 };
// Four waves dying away from the one end (cos, sin) and from the other.
type Give = { a: number; long: number; waves: Pt3[] };
// (Longer than this from the one to the other, ms, and what is left of the one by then
// is next to nothing: each on its own.)
const APART_MS = 400;
const speedOf = (v: Pt3): number => Math.hypot(v.x, v.y, v.z);
const offBy = (turn: Turn, own: Going): Off => ({
	p: {
		x: turn.at.p.x - own.p.x,
		y: turn.at.p.y - own.p.y,
		z: turn.at.p.z - own.p.z,
	},
	v: {
		x: turn.at.v.x - own.v.x,
		y: turn.at.v.y - own.v.y,
		z: turn.at.v.z - own.v.z,
	},
});
const NOWHERE: Off = { p: { x: 0, y: 0, z: 0 }, v: { x: 0, y: 0, z: 0 } };
// IN HIS FINGERS. A man on film taking a pass has his hands up in front of where he
// has it, and they hardly move as it hits them: it comes through his fingers to his
// palms and has stopped there a frame later. And as he throws it the last of its speed
// is his wrists coming over, not his arms. So as filmed, his arms that man's, it is the
// ball that goes on, from where he meets it (see caughtAt) to where his hands have it,
// slowing down all the way, and that is brought up to its speed just as it leaves him -
// never his hands with it, a foot out and back in a tenth of a second.
const FINGERS = 90;
const FLICKS = 30;
const giveOf = (
	long: number,
	{ p: p0, v: v0 }: Off = NOWHERE,
	{ p: p1, v: v1 }: Off = NOWHERE,
	filmed = 0,
): Give => {
	const own = Math.max(
		SETTLES[0],
		Math.min(
			SETTLES[1],
			FARTHEST * Math.max(speedOf(v0) / GIVES, speedOf(v1) / SENDS),
		),
	);
	const came = speedOf(v0);
	const quick =
		came > 0 ? Math.min(FINGERS, came / Math.max(0.01, speedOf(p0))) : FLICKS;
	const a = filmed > 0 ? own + Math.max(0, quick - own) * filmed : own;
	const E = Math.exp(-a * long);
	const C = E * Math.cos(a * long);
	const S = E * Math.sin(a * long);
	const waves = [0, 1, 2, 3].map(() => ({ x: 0, y: 0, z: 0 }));
	// (What the two ends have alike, and what they don't: two numbers each.)
	const two = (
		m: readonly [number, number, number, number],
		p: number,
		v: number,
	): [number, number] => {
		const by = m[0] * m[3] - m[1] * m[2];
		return [(p * m[3] - m[1] * v) / by, (m[0] * v - m[2] * p) / by];
	};
	for (const i of ["x", "y", "z"] as const) {
		const [c, d] = two(
			[1 + C, S, C + S - 1, 1 - C + S],
			p0[i] + p1[i],
			(v0[i] - v1[i]) / a,
		);
		const [e, f] = two(
			[1 - C, -S, -1 - C - S, 1 + C - S],
			p0[i] - p1[i],
			(v0[i] + v1[i]) / a,
		);
		waves[0]![i] = (c + e) / 2;
		waves[1]![i] = (d + f) / 2;
		waves[2]![i] = (c - e) / 2;
		waves[3]![i] = (d - f) / 2;
	}
	return { a, long, waves };
};
const givenAt = ({ a, long, waves }: Give, s: number, out: Pt3): void => {
	const u = a * Math.max(0, Math.min(long, s));
	const w = a * long - u;
	const [E, F] = [Math.exp(-u), Math.exp(-w)];
	add3(out, waves[0]!, E * Math.cos(u));
	add3(out, waves[1]!, E * Math.sin(u));
	add3(out, waves[2]!, F * Math.cos(w));
	add3(out, waves[3]!, F * Math.sin(w));
};
const cameIn = (tl: CourtTimeline, s: Spell, bodyFor: BodyFor): Off | null => {
	if (s.in === undefined) {
		const turn = s.came?.();
		s.in = turn ? offBy(turn, carriedAt(tl, s, s.t0, bodyFor)) : null;
	}
	return s.in;
};
const goesOut = (tl: CourtTimeline, s: Spell, bodyFor: BodyFor): Off | null => {
	if (s.out === undefined) {
		const turn = s.goes?.();
		s.out = turn ? offBy(turn, carriedAt(tl, s, s.t1 - 0.01, bodyFor)) : null;
	}
	return s.out;
};
// (How far off his move it is at t, for that.)
const giveAt = (
	tl: CourtTimeline,
	s: Spell,
	t: number,
	bodyFor: BodyFor,
	out: Pt3,
): void => {
	const long = Math.max(0.01, (s.t1 - s.t0) / 1000);
	const at = (t - s.t0) / 1000;
	const come = t - s.t0 < APART_MS ? cameIn(tl, s, bodyFor) : undefined;
	const go = s.t1 - t < APART_MS ? goesOut(tl, s, bodyFor) : undefined;
	const took = come ? (s.took ?? 0) : 0;
	const sent = go ? (s.sent ?? 0) : 0;
	if (s.t1 - s.t0 < APART_MS && took <= 0 && sent <= 0) {
		s.take ??= giveOf(long, come ?? undefined, go ?? undefined);
		givenAt(s.take, at, out);
		return;
	}
	if (t - s.t0 < APART_MS) {
		s.take ??= giveOf(long, come ?? undefined, undefined, took);
		givenAt(s.take, at, out);
	}
	if (s.t1 - t < APART_MS) {
		s.send ??= giveOf(long, undefined, go ?? undefined, sent);
		givenAt(s.send, at, out);
	}
};
// (And out of his own chest and face with it as he does, a step at a time, evened out
// the same: nothing at either end.)
const clearedBy = (
	tl: CourtTimeline,
	s: Spell,
	k: number,
	bodyFor: BodyFor,
): Pt3 | undefined => {
	const last = Math.round((s.t1 - s.t0) / s.step);
	if (k < 2 || k > last - 2) {
		return undefined;
	}
	const had = s.clear.get(k);
	if (had !== undefined) {
		return had ?? undefined;
	}
	const p = { x: 0, y: 0, z: 0 };
	giveAt(tl, s, s.t0 + k * s.step, bodyFor, p);
	let by: Pt3 | undefined;
	if (Math.hypot(p.x, p.y, p.z) > 0.05 || s.slams) {
		add3(p, evened(tl, s, k, bodyFor), 1);
		const t = Math.max(s.his + 0.3, Math.min(s.t1 - 0.3, s.t0 + k * s.step));
		const body = bodyFor(s.pid);
		const { x, y, z } = p;
		const iron = s.slams && roundIron(p);
		// (Nor into the man on him.)
		const off = outOfMen(tl, t, p, (pid) => pid === s.pid, bodyFor, lookAt);
		if (off) {
			p.x += off.x;
			p.y += off.y;
		}
		const st = s.own.get(k)?.st ?? evalPlayer(tl, s.pid, t);
		const own = outOfHim(withBody(st, body), body, p);
		by =
			iron || off || own ? { x: p.x - x, y: p.y - y, z: p.z - z } : undefined;
	}
	s.clear.set(k, by ?? null);
	return by;
};
// (So many steps of it before and after a moment are read for it.)
const CLEAR_BACK = 3;
const CLEAR_ON = 4;
const carried = (
	tl: CourtTimeline,
	t: number,
	s: Spell,
	bodyFor: BodyFor,
): Pt3 => {
	const { p } = carriedAt(tl, s, t, bodyFor);
	giveAt(tl, s, t, bodyFor, p);
	const at = Math.max(0, (t - s.t0) / s.step);
	const k = Math.floor(at);
	const last = Math.round((s.t1 - s.t0) / s.step);
	for (const [j, w] of splineAt(at - k).entries()) {
		const n = k - 1 + j;
		if (n < 2 || n > last - 2) {
			continue;
		}
		for (let i = -2; i <= 2; i++) {
			const by = clearedBy(tl, s, n + i, bodyFor);
			if (by) {
				add3(p, by, w * EVEN[Math.abs(i)]!);
			}
		}
	}
	const over = s.slams ? throwsDown(s, t) : 0;
	if (over > 0) {
		s.goesAt ??= ballOfGame(tl, s.pid, s.t1 - 1).z;
		overIron(p, s.goesAt, over);
	}
	return p;
};

// THE BALL AS IT IS DRAWN, at t: evalBall's, on the way it really goes. (`ride`:
// in somebody's hands, how far off where his move has it they and it are, feet; and
// whose they are. `alone`: how much of that is the ball in his fingers, his hands
// where they are.)
export type BallDrawn = BallState & { ride?: Pt3; rider?: number; alone?: Pt3 };
export const ballDrawn = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): BallDrawn => {
	const now = heldOrFree(tl, t, bodyFor);
	if (now && "p" in now) {
		const { x, y, z } = now.p;
		return {
			...evalBall(tl, t, bodyFor, true),
			x,
			y,
			z: Math.max(BALL_R, z),
		};
	}
	const own = evalBall(tl, t, bodyFor);
	if (!now) {
		return own;
	}
	const p = carried(tl, t, now, bodyFor);
	// (Met a moment before he would have had it: where his hands have it then.)
	const his = t < now.his ? evalBall(tl, now.his + 0.3, bodyFor) : own;
	return {
		...own,
		...p,
		z: Math.max(BALL_R, p.z),
		rider: now.pid,
		ride: { x: p.x - his.x, y: p.y - his.y, z: p.z - his.z },
		...inFingers(now, t),
	};
};
const inFingers = (s: Spell, t: number): { alone: Pt3 } | undefined => {
	let alone: Pt3 | undefined;
	const add = (g: Give | undefined, near: number, w: number): void => {
		if (g && w > 0 && (near / 1000) * g.a < 8) {
			const p = { x: 0, y: 0, z: 0 };
			givenAt(g, (t - s.t0) / 1000, p);
			add3((alone ??= { x: 0, y: 0, z: 0 }), p, w);
		}
	};
	add(s.in ? s.take : undefined, t - s.t0, s.took ?? 0);
	add(s.out ? s.send : undefined, s.t1 - t, (s.sent ?? 0) * (1 - FOREARMS));
	return alone && { alone };
};

// PUT IN A TEAMMATE'S HANDS, no farther than the two of them reach and no faster than
// a hand goes: not thrown, it never leaves the one's hands till the other's are on it
// (feet, and feet a second). (Between the two of them it hung in the air a fifth of a
// second, some 70 times a game: staged games, 12-26.)
const OVER_FAR = 2.2;
const OVER_FAST = 13;
type FlySeg = Extract<BallSeg, { kind: "fly" }>;
type HandOver = {
	seg: FlySeg;
	from: number;
	to: number;
	a?: Going;
	b?: Going;
};
const handOvers = new WeakMap<BallSeg, HandOver | null>();
const handOver = (
	tl: CourtTimeline,
	seg: BallSeg,
	bodyFor: BodyFor,
): HandOver | undefined => {
	if (seg.kind !== "fly" || !("pid" in seg.from) || !("pid" in seg.to)) {
		return undefined;
	}
	const had = handOvers.get(seg);
	if (had !== undefined) {
		return had ?? undefined;
	}
	const { from, to, t0, t1 } = seg;
	const i = ballIndexAt(tl, t0);
	let over: HandOver | null = null;
	if (
		holds(tl.ball[i - 1], from.pid) &&
		holds(tl.ball[i + 1], to.pid) &&
		tl.tracks.get(from.pid)?.team === tl.tracks.get(to.pid)?.team
	) {
		const a = ballOf(tl, t0 - 0.5, bodyFor);
		const b = ballOf(tl, t1 + 0.5, bodyFor);
		const far = Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z);
		if (far < OVER_FAR && far * 1000 < OVER_FAST * (t1 - t0)) {
			over = { seg, from: from.pid, to: to.pid };
		}
	}
	handOvers.set(seg, over);
	return over ?? undefined;
};
// (From how the one carries it into how the other does.)
const onHandOver = (
	tl: CourtTimeline,
	over: HandOver,
	t: number,
	bodyFor: BodyFor,
): Going => {
	const { seg, from, to } = over;
	const his = (pid: number, at: number, leaves: boolean): Going => {
		const s = spellAt(tl, ballIndexAt(tl, at), pid, at, bodyFor);
		return carriedAt(tl, s, leaves ? s.t1 - 0.01 : s.t0, bodyFor);
	};
	const a = (over.a ??= his(from, seg.t0 - 1, true));
	const b = (over.b ??= his(to, seg.t1 + 1, false));
	const T = (seg.t1 - seg.t0) / 1000;
	const u = Math.max(0, Math.min(1, (t - seg.t0) / 1000 / T));
	const l = 1 - u;
	const p = { x: 0, y: 0, z: 0 };
	const v = { x: 0, y: 0, z: 0 };
	add3(p, a.p, l * l * (1 + 2 * u));
	add3(p, a.v, l * l * u * T);
	add3(p, b.p, u * u * (1 + 2 * l));
	add3(p, b.v, -u * u * l * T);
	add3(v, a.p, (-6 * u * l) / T);
	add3(v, b.p, (6 * u * l) / T);
	add3(v, a.v, l * (l - 2 * u));
	add3(v, b.v, u * (u - 2 * l));
	return { p, v };
};
// (The hands of the two of them on it meanwhile, how much each: as they were on it a
// moment before he let it go, as they will be once the other has it. The other's
// come to it while it is still held out to him: this long before, ms.)
const OVER_TO_MS = 120;
export const handsOver = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): { pid: number; at: number; w: number }[] => {
	const { ball } = tl;
	let i = ballIndexAt(tl, t);
	if (ball[i]?.kind === "hold") {
		i++;
	}
	const seg = ball[i];
	const over =
		seg && seg.t0 - t < OVER_TO_MS ? handOver(tl, seg, bodyFor) : undefined;
	if (!over) {
		return [];
	}
	const { t0, t1 } = over.seg;
	const mid = (t0 + t1) / 2;
	return [
		...(t >= t0
			? [
					{
						pid: over.from,
						at: t0 - 1,
						w: 1 - smooth01((t - mid) / (t1 - mid)),
					},
				]
			: []),
		{
			pid: over.to,
			at: t1 + 1,
			w: smooth01((t - t0 + OVER_TO_MS) / (mid - t0 + OVER_TO_MS)),
		},
	];
};

// HIS HANDS ON IT JUST BEFORE HE HAS IT, AND JUST AFTER: out to meet it, and on after
// it a little way as it leaves them (feet, across the floor and up; whose).
const REACHES_MS = 140;
const REACHES = 0.7;
const FOLLOWS = 24;
const FOLLOWS_MS = (Math.PI * 1000) / FOLLOWS;
// (`near`: how near that is, 1 as he has it, 0 out of its way.)
export type HandsBy = {
	pid: number;
	by: Pt3;
	at: number;
	leaves: boolean;
	near: number;
};
export const handsBy = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): HandsBy[] => {
	const out: HandsBy[] = [];
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (!seg) {
		return out;
	}
	const by = (pid: number, at: number, leaves: boolean): void => {
		const j = ballIndexAt(tl, at);
		const s = spellAt(tl, j, pid, at, bodyFor);
		const come = leaves ? null : cameIn(tl, s, bodyFor);
		const go = leaves ? goesOut(tl, s, bodyFor) : null;
		const p = { x: 0, y: 0, z: 0 };
		if (go) {
			const u = (FOLLOWS * (t - s.t1)) / 1000;
			const e = Math.exp(-u);
			const his = 1 - (s.sent ?? 0) * (1 - FOREARMS);
			add3(p, go.p, e * (Math.cos(u) + Math.sin(u)) * his);
			add3(p, go.v, ((e * Math.sin(u)) / FOLLOWS) * his);
		} else if (come) {
			// (Going back with it already as it gets there.)
			const u = 1 - (s.t0 - t) / REACHES_MS;
			const T = REACHES_MS / 1000;
			const far = (speedOf(come.v) * T * 4) / 27;
			const his = 1 - (s.took ?? 0);
			add3(p, come.p, u * u * (3 - 2 * u) * his);
			add3(
				p,
				come.v,
				u * u * (u - 1) * T * Math.min(1, REACHES / (far || 1)) * his,
			);
		}
		const at1 = leaves ? s.t1 : s.t0;
		const near = smooth01(
			1 - (leaves ? (t - at1) / FOLLOWS_MS : (at1 - t) / REACHES_MS),
		);
		if (near > 0) {
			out.push({ pid, by: p, at: at1, leaves, near });
		}
	};
	if (seg.kind === "hold") {
		const b = bounceAt(tl, i, t);
		if (b && t > b.off && t < b.on) {
			if (t - b.off < FOLLOWS_MS) {
				by(b.pid, b.off - 1, true);
			}
			if (b.on - t < REACHES_MS) {
				by(b.pid, b.on + 1, false);
			}
		}
		return out;
	}
	if (handOver(tl, seg, bodyFor)) {
		return out;
	}
	const { stops } = wayOf(tl, i, bodyFor);
	const from = stops[0];
	const to = stops.at(-1);
	if (from?.pid !== undefined && t > from.t && t - from.t < FOLLOWS_MS) {
		by(from.pid, from.t - 1, true);
	}
	if (to?.pid !== undefined && t < to.t && to.t - t < REACHES_MS + 60) {
		const k = ballIndexAt(tl, to.t - 0.5);
		const has = toMan(tl.ball[k]) === to.pid ? caughtAt(tl, k, bodyFor) : to.t;
		if (t < has && has - t < REACHES_MS) {
			by(to.pid, has + 1, false);
		}
	}
	return out;
};
// WHAT THE FRAMES OF THE NEXT STEP READ of all this, a little at a time in the ones
// before it (see courtFrames.ts stepSoon): the piece of it coming up - whose hands it
// comes into, and how it leaves them -, a moment of it to a piece. (No more of them
// than this: most of the time there are two or three to do.)
const NEXT_PIECES = 20;
const FREE_ON = [300, 600];
export const ballNext = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): (() => void)[] => {
	const from = stepOf(t) + ROOM_STEP;
	return ballOver(tl, from, from + ROOM_STEP, bodyFor, NEXT_PIECES);
};
// (And from one moment to another, for a frame cut to: see scene.ts cutAhead. In so
// many pieces.)
export const ballOver = (
	tl: CourtTimeline,
	from: number,
	to: number,
	bodyFor: BodyFor,
	pieces: number,
): (() => void)[] => {
	const todo: (() => void)[] = [];
	const seen = new Set<Spell>();
	const inHand = (s: Spell): void => {
		if (seen.has(s)) {
			return;
		}
		seen.add(s);
		const last = Math.round((s.t1 - s.t0) / s.step);
		const own = (a: number, b: number): void => {
			for (let k = Math.max(0, a); k <= Math.min(last, b); k++) {
				if (!s.own.has(k)) {
					todo.push(() => {
						ownAt(tl, s, k, bodyFor);
					});
				}
			}
		};
		// (As far on as evened and clearedBy look.)
		const on = 2 * EVEN.length;
		const at = (m: number): number => Math.floor((m - s.t0) / s.step);
		if (s.in === undefined && s.came) {
			own(0, 1 + on);
			todo.push(() => {
				s.came?.();
			});
		}
		own(at(from) - on, at(to) + on);
		// (A moment is drawn from the steps this far either side of it: see carried.)
		const read = to + CLEAR_ON * s.step;
		if (
			s.out === undefined &&
			s.goes &&
			(s.t1 - s.t0 < APART_MS || s.t1 - read < APART_MS)
		) {
			own(last - on, last);
			todo.push(() => {
				s.goes?.();
			});
		}
		for (let k = at(from) - CLEAR_BACK; k <= at(read); k++) {
			todo.push(() => {
				clearedBy(tl, s, k, bodyFor);
			});
		}
	};
	for (const m of [from, to, to + REACHES_MS]) {
		todo.push(() => {
			if (m < tl.end) {
				const now = heldOrFree(tl, m, bodyFor);
				if (now && !("p" in now)) {
					inHand(now);
				}
			}
		});
	}
	// (And what his hands do about it, just before he has it and just after.)
	for (const m of [from, to]) {
		todo.push(() => {
			if (m < tl.end) {
				handsBy(tl, m, bodyFor);
			}
		});
	}
	// (Then, time left for it, on where it is free further on: every man in its way
	// on all of that is worked out before it is anywhere on it.)
	for (const m of FREE_ON) {
		todo.push(() => {
			if (to + m < tl.end && isFree(tl.ball[ballIndexAt(tl, to + m)])) {
				heldOrFree(tl, to + m, bodyFor);
			}
		});
	}
	return Array.from({ length: pieces }, () => () => {
		aLittle(tl, todo);
	});
};

// In an official's hands: how far off where he has it they and it are (feet).
export const officialsBy = (
	tl: CourtTimeline,
	t: number,
	bodyFor: BodyFor,
): Pt3 | undefined => {
	const i = ballIndexAt(tl, t);
	if (!isFree(tl.ball[i])) {
		return undefined;
	}
	const way = wayOf(tl, i, bodyFor);
	return way.stops[stopBefore(way, t)]?.his?.(t);
};
