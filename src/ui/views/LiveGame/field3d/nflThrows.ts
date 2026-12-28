import type { BallSeg, Leg, Part, Play } from "./director.ts";
import type { Pt } from "./geometry.ts";
import type { Move } from "./poses.ts";

// THROWN FROM HIS FEET, as a quarterback who has set himself throws it: told to
// the network that moves him (see nflMover.ts) as when it goes, which way, and
// where his hand is then. The rest is his own: side on to it, a stride at it, his
// hips round ahead of his shoulders, his elbow up and through, and his back foot
// coming on after it. Taught on NFL quarterbacks' throws, read off film (see
// tools/court3d-mover).

export type Throw = {
	// When it leaves his hand, which way (radians, on the field), and where to.
	t: number;
	way: number;
	to: Pt;
	left: boolean;
	legs: readonly [number, number];
};
const THROWS = new Set<Move>(["throwWind", "throwFollow"]);

const throwsBy = new WeakMap<Part, Throw[]>();
export const throwsOf = (play: Play, part: Part): readonly Throw[] => {
	const had = throwsBy.get(part);
	if (had) {
		return had;
	}
	const out: Throw[] = [];
	throwsBy.set(part, out);
	const { legs } = part;
	for (const [k, s] of play.ball.entries()) {
		const was: BallSeg | undefined = play.ball[k - 1];
		if (s.kind !== "fly" || was?.kind !== "held" || was.pid !== part.pid) {
			continue;
		}
		const at = legs.findIndex(
			(l) => l.move === "throwWind" && Math.abs(l.t1 - s.t0) < 5,
		);
		if (at < 0) {
			continue;
		}
		let a = at;
		while (legs[a - 1]?.move === "throwWind") {
			a--;
		}
		out.push({
			t: s.t0,
			way: Math.atan2(s.to.y - s.from.y, s.to.x - s.from.x),
			to: s.to,
			left: legs[at]!.mirrored === true,
			legs: [a, legs[at + 1]?.move === "throwFollow" ? at + 1 : at],
		});
	}
	return out;
};
// Whether what he does in this leg is part of one.
export const throwIn = (play: Play, part: Part, l: Leg): boolean => {
	if (!THROWS.has(l.move)) {
		return false;
	}
	const k = part.legs.indexOf(l);
	return throwsOf(play, part).some((x) => k >= x.legs[0] && k <= x.legs[1]);
};

// He is at it from so long before it goes till so long after (ms).
const FROM = 450;
const TILL = 200;
export const throwAt = (
	play: Play,
	part: Part,
	t: number,
	before = FROM,
	after = TILL,
): Throw | undefined =>
	throwsOf(play, part).find((x) => t > x.t - before && t < x.t + after);

// Where his wrist is as it goes: so far ahead of his hips the way he throws, out
// to that side of him, and up (feet).
const AHEAD = 0.74;
const ASIDE = 0.68;
const UP = 6.98;
export const lets = (x: Throw, hips: Pt) => {
	const c = Math.cos(x.way);
	const s = Math.sin(x.way);
	// (Down the field y goes to his right.)
	const side = x.left ? -ASIDE : ASIDE;
	return {
		x: hips.x + c * AHEAD - s * side,
		y: hips.y + s * AHEAD + c * side,
		z: UP,
	};
};

// WHICH WAY HE FACES IN IT, off the way it goes (degrees, to his throwing side; so
// many ms from when it goes): side on, round through it, and on past it. Into it
// and out of it from the way the play has him over so long.
const TURN_AT = [-460, -350, -230, -120, -60, 0, 50, 110, 230] as const;
const TURN = [87, 78, 59, 33, 14, -2, -12, -22, -36] as const;
const EASE = 250;
export const turnedIn = (
	play: Play,
	part: Part,
	t: number,
	is: number,
): number => {
	const first = TURN_AT[0];
	const last = TURN_AT.at(-1)!;
	const x = throwAt(play, part, t, EASE - first, EASE + last);
	if (!x) {
		return is;
	}
	const at = t - x.t;
	const u = Math.min(1, Math.min(at - first + EASE, last + EASE - at) / EASE);
	let k = 0;
	while (k + 2 < TURN_AT.length && at > TURN_AT[k + 1]!) {
		k++;
	}
	const v = Math.min(
		1,
		Math.max(0, (at - TURN_AT[k]!) / (TURN_AT[k + 1]! - TURN_AT[k]!)),
	);
	const deg = TURN[k]! + (TURN[k + 1]! - TURN[k]!) * v;
	const to = x.way + ((x.left ? -deg : deg) * Math.PI) / 180;
	const by = to - is;
	return is + Math.atan2(Math.sin(by), Math.cos(by)) * u * u * (3 - 2 * u);
};

// HE STEPS UP INTO IT: his hips go on at least so far the way he throws it as his
// front foot comes down, and so far again as he comes through over it (feet; so
// long before it goes and after, ms) - set in his spot, or still going back as he
// lets it go, no quarterback throws it. What the play has him short of that he goes
// on by, and is back where it has him so long after.
const STEPS = 0.65;
const THROUGH = 0.45;
const STEP_MS = [450, 350] as const;
const STEP_MOST = 1.3;
const BACK_MS = 2000;
const steps = new WeakMap<Throw, readonly [number, number]>();
export const stepUp = (
	play: Play,
	part: Part,
	t: number,
	spot: (t: number) => Pt,
): Pt | undefined => {
	const [before, after] = STEP_MS;
	const x = throwAt(play, part, t, before, after + BACK_MS);
	if (!x) {
		return undefined;
	}
	let by = steps.get(x);
	if (!by) {
		const [a, b, c] = [x.t - before, x.t, x.t + after].map(spot);
		const short = (p: Pt, q: Pt, want: number) => {
			const gone =
				(q.x - p.x) * Math.cos(x.way) + (q.y - p.y) * Math.sin(x.way);
			return Math.min(STEP_MOST, Math.max(0, want - gone));
		};
		by = [short(a!, b!, STEPS), short(b!, c!, THROUGH)];
		steps.set(x, by);
	}
	const at = t - x.t;
	const ease = (u: number) => {
		const v = Math.min(1, Math.max(0, u));
		return v * v * (3 - 2 * v);
	};
	const go =
		at < after
			? by[0] * ease((at + before) / (before + 60)) +
				by[1] * ease((at + 60) / (after + 60))
			: (by[0] + by[1]) * (1 - ease((at - after) / BACK_MS));
	return { x: Math.cos(x.way) * go, y: Math.sin(x.way) * go };
};
