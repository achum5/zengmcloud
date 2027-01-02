// OUT OF THE NET, NOBODY'S TILL HE GETS TO IT. A basket: who takes it out, and
// where and when he has it, is the director's - from where the director had him.
// Where he is by then is the floor's doing: one time in four he was more than 3
// feet off it still, up to 19, and the ball went to him all the same - off the
// net or the floor and across the court at 15 to 30 ft/s, or knocked flat out of
// the air (four games, 362 baskets). The ball did not wait for him: it does now.
//
// It goes as a ball goes: down out of the net, up off the floor with most of what
// it came down with, a little lower and slower each time, and rolls (floorRoll.ts).
// He goes after it from where the floor has him, and has it where he first gets a
// hand to it: as it drops out to his chest, on the hop, or off the floor.

import type { BallSeg, CourtTimeline, Track } from "../director.ts";
import { BALL_R } from "../geometry.ts";
import { GRAVITY } from "../evaluate.ts";
import {
	floorRoll,
	floorRollAt,
	floorTouches,
	OUT_CAP,
	roomOnFloor,
} from "../floorRoll.ts";
import type { Pt, Pt3 } from "../geometry.ts";
import { runMs } from "../motion.ts";
import { SAMPLE_MS } from "../physics.ts";
import { releaseAt } from "../poses.ts";

// (Off the floor no higher than this, feet, as the director has it: NBA_BOUNCE.)
const HIGHEST = 5;
// (How long a ball nobody takes is looked at, ms.)
const LOOSE_MOST = 5000;
const LOOK = 20;

// ITS WAY, from as it goes in till it lies still.
export type NetWay = {
	// (In tl.ball: the play at the rim, and his hold of it.)
	path: number;
	hold: number;
	t0: number;
	at: (t: number) => Pt3;
	// On the floor for good from then - and before that, how high the bounce it is
	// in at t takes it (feet).
	rolls: number;
	top: (t: number) => number;
	// The pieces of it from the end of the play at the rim till t, into his hands.
	legs: (t: number, pid: number) => BallSeg[];
};
export const netWayOf = (
	ball: readonly BallSeg[],
	from: number,
): NetWay | undefined => {
	let path = -1;
	let hold = -1;
	for (const [i, s] of ball.entries()) {
		if (s.kind === "path" && (s.t1 >= from || path < 0) && s.t0 <= from + 1) {
			path = i;
		} else if (s.kind === "hold" && s.t0 > from) {
			hold = i;
			break;
		}
	}
	const play = ball[path];
	if (play?.kind !== "path" || hold < 0 || play.t1 < from) {
		return undefined;
	}
	// (Nobody's all the way: not thrown, nor knocked by anybody.)
	for (let i = path + 1; i < hold; i++) {
		const s = ball[i]!;
		if (
			s.kind === "path" ||
			s.kind === "hold" ||
			(s.kind === "fly" && ("pid" in s.from || s.off !== undefined))
		) {
			return undefined;
		}
	}
	const { pts } = play;
	const n = pts.length / 3;
	if (n < 6) {
		return undefined;
	}
	const p = (j: number): Pt3 => ({
		x: pts[j * 3]!,
		y: pts[j * 3 + 1]!,
		z: pts[j * 3 + 2]!,
	});
	const end = p(n - 1);
	const down = end.z <= BALL_R + 0.05;
	// (How it is going as it leaves it: before it is on the floor.)
	const k = down ? n - 2 : n - 1;
	const a = p(k - 2);
	const b = p(k);
	const dt = (2 * SAMPLE_MS) / 1000;
	const v = {
		x: (b.x - a.x) / dt,
		y: (b.y - a.y) / dt,
		z: (b.z - a.z) / dt - (GRAVITY * dt) / 2,
	};
	if (v.z >= 0) {
		return undefined;
	}
	const s = down
		? 0
		: (v.z + Math.sqrt(v.z * v.z + 2 * GRAVITY * (end.z - BALL_R))) / GRAVITY;
	const F = { x: end.x + v.x * s, y: end.y + v.y * s, z: BALL_R };
	const land = play.t1 + s * 1000;
	const along = Math.hypot(v.x, v.y);
	const ux = along > 1e-6 ? v.x / along : 1;
	const uy = along > 1e-6 ? v.y / along : 0;
	const roll = floorRoll(
		{
			x: v.x,
			y: v.y,
			z: -Math.min(GRAVITY * s - v.z, Math.sqrt(2 * GRAVITY * HIGHEST) / 0.76),
		},
		roomOnFloor(F, ux, uy, -OUT_CAP),
		LOOSE_MOST / 1000,
		true,
	);
	const hops = floorTouches(roll);
	const onFloor = (ms: number): Pt3 => {
		const r = floorRollAt(roll, ms / 1000);
		return { x: F.x + roll.ux * r.along, y: F.y + roll.uy * r.along, z: r.z };
	};
	const at = (t: number): Pt3 => {
		if (t < play.t1) {
			const f = Math.max(0, (t - play.t0) / SAMPLE_MS);
			const q = p(Math.min(n - 1, Math.floor(f)));
			const r = p(Math.min(n - 1, Math.floor(f) + 1));
			const u = f % 1;
			return {
				x: q.x + (r.x - q.x) * u,
				y: q.y + (r.y - q.y) * u,
				z: q.z + (r.z - q.z) * u,
			};
		}
		if (t < land) {
			const u = (t - play.t1) / 1000;
			return {
				x: end.x + v.x * u,
				y: end.y + v.y * u,
				z: end.z + v.z * u - 0.5 * GRAVITY * u * u,
			};
		}
		return onFloor(t - land);
	};
	const rolls = land + hops.at(-1)!.s * 1000;
	return {
		path,
		hold,
		t0: play.t0,
		at,
		rolls,
		top: (t) => {
			const hop = hops.findLast((h) => land + h.s * 1000 <= t);
			return hop ? BALL_R + (hop.up * hop.up) / (2 * GRAVITY) : Infinity;
		},
		legs: (t, pid) => {
			const hand = { pid };
			// (Taken before the play at the rim is over: only as much of it.)
			if (t <= play.t1) {
				const last = Math.max(
					2,
					Math.floor((t - INTO_HANDS - play.t0) / SAMPLE_MS),
				);
				const t1 = play.t0 + last * SAMPLE_MS;
				return [
					{
						...play,
						t1,
						pts: pts.slice(0, (last + 1) * 3),
						...(play.turns
							? { turns: play.turns.slice(0, (last + 1) * 4) }
							: {}),
					},
					{ kind: "fly", t0: t1, t1: t, from: p(last), to: hand },
				];
			}
			const out: BallSeg[] = [play];
			if (t <= land) {
				out.push({ kind: "fly", t0: play.t1, t1: t, from: end, to: hand });
				return out;
			}
			if (land > play.t1) {
				out.push({ kind: "fly", t0: play.t1, t1: land, from: end, to: F });
			}
			if (t >= rolls) {
				const to = onFloor(t - land);
				out.push({
					kind: "bounce",
					t0: land,
					t1: t,
					from: F,
					to: { x: to.x, y: to.y },
					hops: hops.length,
					h0: (roll.up * roll.up) / (2 * GRAVITY),
					free: roll,
				});
				return out;
			}
			for (const [i, hop] of hops.entries()) {
				const t0 = land + hop.s * 1000;
				const next = hops[i + 1];
				const t1 = next ? land + next.s * 1000 : Infinity;
				const from2 = { ...onFloor(t0 - land), z: BALL_R };
				if (t <= t1) {
					out.push({ kind: "fly", t0, t1: t, from: from2, to: hand });
					break;
				}
				out.push({
					kind: "fly",
					t0,
					t1,
					from: from2,
					to: { ...onFloor(t1 - land), z: BALL_R },
				});
			}
			return out;
		},
	};
};
// (On its way into them so long, ms, off a play cut short: see director.ts
// NET_CATCH_MS.)
const INTO_HANDS = 90;

// HOW HE TAKES IT, by where it is then: up at his chest, down low, or bent to it
// on the floor. (Where his hands are for each - see poses.ts - and between which
// heights the ball is, feet.)
type How = {
	anim: "catch" | "snatch" | "pickup";
	reach: number;
	// (So long before he has it and after, ms.)
	before: number;
	after: number;
};
let hands: { high: How; low: How; floor: How; z: number[] } | undefined;
const handsAt = () => {
	hands ??= (() => {
		const chest = releaseAt("catch", 0.45);
		const low = releaseAt("snatch", 0.36);
		return {
			high: { anim: "catch", reach: chest.f, before: 198, after: 242 },
			low: { anim: "snatch", reach: low.f, before: 200, after: 350 },
			floor: {
				anim: "pickup",
				reach: releaseAt("pickup", 0.58).f,
				before: 594,
				after: 506,
			},
			z: [low.u - 0.6, chest.u - 0.9, chest.u + 0.7],
		};
	})();
	return hands;
};
const howAt = (way: NetWay, t: number): How | undefined => {
	const { high, low, floor, z } = handsAt();
	// (Bouncing no higher than that any more: down to it, the same.)
	if (t >= way.rolls || way.top(t) < z[0]!) {
		return floor;
	}
	const h = way.at(t).z;
	return h < z[0]! || h > z[2]! ? undefined : h < z[1]! ? low : high;
};

export type Taking = {
	pid: number;
	way: NetWay;
	// When he has it as the director has him; when he does, and how, and where he
	// is then.
	was: number;
	t: number;
	how: How;
	spot: Pt;
	// On with what he does next with it (thrown in, say) from then.
	next: number;
};
// (There and set this long before it is, ms; going at it no quicker than this,
// ft/s: see inGame.ts CUT_EASE.)
const SET = 80;
const IN_CLOSE = 0.8;
const GOES = 13.9;
// (No sooner than so long before the director has it: ms. And with it this long, at
// the least, and as long as it takes him over to where he goes with it at this, ft/s,
// before he throws it.)
const SOONER = 500;
const WITH_IT = 350;
const OUT_AT = 11;

// (The soonest he throws it, taken like that and going `out` with it.)
export const outBy = (
	{ t, spot }: Pick<Taking, "t" | "spot">,
	out: Pt | undefined,
): number =>
	t +
	WITH_IT +
	(out ? (Math.hypot(out.x - spot.x, out.y - spot.y) / OUT_AT) * 1000 : 0);

// Where and when `man` has it, at `p` going `v` at `go`, off after it from then.
export const takesIt = (
	way: NetWay,
	pid: number,
	was: number,
	go: number,
	p: Pt,
	v: Pt,
	next: number,
	// (Where he is to be by `next`.)
	out: Pt | undefined,
): Taking | undefined => {
	let best: Taking | undefined;
	let least = Infinity;
	const t0 = Math.max(way.t0, was - SOONER, go + 120);
	for (let t = t0; t < t0 + LOOSE_MOST; t += LOOK) {
		const how = howAt(way, t);
		if (!how) {
			continue;
		}
		const b = way.at(t);
		const d = Math.hypot(p.x - b.x, p.y - b.y);
		// (Nearer it than his arms are long, he takes it in close: no step back.)
		const off = Math.min(how.reach, Math.max(d, how.reach - IN_CLOSE));
		const k = d > 1e-6 ? off / d : 0;
		const spot = { x: b.x + (p.x - b.x) * k, y: b.y + (p.y - b.y) * k };
		if (outBy({ t, spot }, out) > next) {
			continue;
		}
		const far = Math.abs(d - off);
		const toward = d > 1e-6 ? ((b.x - p.x) * v.x + (b.y - p.y) * v.y) / d : 0;
		const late =
			go + (far < 0.3 ? 0 : runMs(far, GOES, Math.max(0, toward))) + SET - t;
		if (late < least) {
			least = late;
			best = { pid, way, was, t, how, spot, next };
		}
		if (late <= 0) {
			break;
		}
	}
	return best;
};

// How far off it his hands are (ft), at `p` going `v`: out in front of him, and he
// can only turn to it so far from the way he is running as he takes it.
const RUNS = 3;
export const offHands = (p: Pt, v: Pt, b: Pt, reach: number): number => {
	const x = b.x - p.x;
	const y = b.y - p.y;
	const d = Math.hypot(x, y);
	const pace = Math.hypot(v.x, v.y);
	if (d <= reach || pace < RUNS) {
		return Math.max(0, d - reach);
	}
	const along = (x * v.x + y * v.y) / (d * pace);
	const w = Math.max(0, 1 - 2 * along);
	const hx = x / d + (v.x / pace) * w;
	const hy = y / d + (v.y / pace) * w;
	const h = Math.max(1e-6, Math.hypot(hx, hy));
	return Math.hypot(x - (hx / h) * reach, y - (hy / h) * reach);
};

// Where he really is by then, `at`: his as he first has his hands on it, near when
// he was to - or where he is nearest to that.
const SEEN = [-240, 700] as const;
const IN_REACH = 0.4;
export const takenAt = (taking: Taking, at: (t: number) => Pt): Taking => {
	const { way, next } = taking;
	let best = taking;
	let least = Infinity;
	const last = Math.min(
		taking.t + SEEN[1],
		Math.max(taking.t, next - WITH_IT * 2),
	);
	for (let t = taking.t + SEEN[0]; t <= last; t += LOOK) {
		const how = howAt(way, t);
		if (!how || t <= way.t0) {
			continue;
		}
		const b = way.at(t);
		const q = at(t);
		const q0 = at(t - 100);
		const off = Math.max(
			0,
			offHands(
				q,
				{ x: (q.x - q0.x) * 10, y: (q.y - q0.y) * 10 },
				b,
				how.reach,
			) - IN_REACH,
		);
		if (off < least - 0.05) {
			least = off;
			best = { ...taking, t, how, spot: q };
		}
		if (off === 0) {
			break;
		}
	}
	return best;
};

const TAKES = new Set(["catch", "snatch", "pickup"]);
// When the director has him take it: as his hands come to it - the ball, held up
// on its way to where he was (see ballMeets.ts), can have got to him later.
export const reachedAt = (tr: Track, way: NetWay, had: number): number => {
	const a = tr.acts.find(
		(x) => TAKES.has(x.anim) && x.t0 > way.t0 && x.t0 <= had,
	);
	return a
		? Math.min(
				had,
				a.anim === "snatch"
					? a.t0 + 200
					: a.t0 + (a.t1 - a.t0) * (a.anim === "catch" ? 0.45 : 0.58),
			)
		: had;
};

// The ball his from then - and his hands up for it, or down to it.
export const layTaken = (
	tl: CourtTimeline,
	tr: Track,
	was: number,
	{ way, pid, t, how }: Taking,
): void => {
	const hold = tl.ball.findIndex(
		(s, i) => i > way.path && s.kind === "hold" && s.pid === pid,
	);
	const his = tl.ball[hold];
	if (his?.kind !== "hold") {
		return;
	}
	tl.ball = [
		...tl.ball.slice(0, way.path),
		...way.legs(t, pid),
		{ ...his, t0: t },
		...tl.ball.slice(hold + 1),
	];
	const b = way.at(t);
	const t0 = t - how.before;
	const t1 = t + how.after;
	tr.acts = [
		...tr.acts.filter(
			(a) => !(TAKES.has(a.anim) && a.t0 > way.t0 && a.t0 <= was + 1),
		),
		{ t0, t1, anim: how.anim, look: { x: b.x, y: b.y } },
	].sort((a, c) => a.t0 - c.t0);
};
