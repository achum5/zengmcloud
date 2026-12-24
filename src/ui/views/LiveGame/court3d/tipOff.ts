import type { Shot } from "./camera.ts";
import { ballSpot } from "./crewSense.ts";
import { tossedOut } from "./officials.ts";
import type { ArenaShot, CourtTimeline } from "./director.ts";
import { BALL_R, whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3, TOSS } from "./geometry.ts";

// THE OPENING TIP, THE WAY IT IS SHOWN ON TV (NBC, Prime Video, the Hawks',
// December 2026): one shot, from the floor at the near sideline about
// midcourt, at the height of the men's heads - all of them round the circle,
// the official between the two who will jump, his back to us - going in
// slowly as they set. It is on the toss too: the picture tall enough for the
// ball at the top of it - then goes with the ball to the man it is tipped to,
// and only then to the game's own camera (see scene.ts arenaAim).

// How far off the middle of the circle the lens is and how tall a slice of
// it there is in the picture - as it starts, and by the toss - and how high
// up it is (all feet).
const FROM = { back: 27, tall: 17.5 };
const TO = { back: 22, tall: 14.2 };
const HIGH = 5.5;
// How far down the picture that height is (a share of it), and how wide the
// picture is for its height: a phone's, squarer, and any other.
const SIT = 0.57;
const WIDE = { narrow: 4 / 3, wide: 16 / 9 };
// It is in close enough this long before the toss (ms), and still from then.
const SET_MS = 300;
// The ball tipped, how far over toward the man it goes to it turns (a share
// of the way), and how long it takes to (ms).
const OVER = 0.65;
const OVER_MS = 1000;
// The ways in tried: so far round from square across the floor (degrees).
const ROUND = 20;
const ROUND_STEP = 4;
const DEG = Math.PI / 180;
// No nearer the front row than this (feet off the floor).
const OFF_FLOOR = 2;
// As wide as a man is, and how near one the lens goes by (feet).
const MAN = 1.4;
const BY = 3;
// The moments it is judged by: so far through the way in (shares of it), the
// later ones more - and the ball up, at the top of it.
const LOOKS = [0.25, 0.5, 0.75, 0.9, 1];
const APEX_MS = 520;
// What it costs not to be side on to the two of them (square across the
// floor: none), to have the better seen of the two hidden, the other one,
// and the ball in the official's hands.
const ASKEW = 4;
const BEST_HID = 1.5;
const OTHER_HID = 0.75;
const BALL_HID = 0.75;

const CIRCLE: Pt = { x: COURT_W / 2, y: COURT_H / 2 };
const ease = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};
const mix = (from: number, to: number, u: number) => from + (to - from) * u;
const halfway = (a: Pt, b: Pt): Pt => ({
	x: (a.x + b.x) / 2,
	y: (a.y + b.y) / 2,
});

const lensAt = (round: number, share: number): Pt3 & { tall: number } => {
	const u = ease(share);
	// (As far back as the front row lets it.)
	const back = Math.min(
		mix(FROM.back, TO.back, u),
		(COURT_H + OFF_FLOOR - CIRCLE.y) / Math.cos(round),
	);
	return {
		x: CIRCLE.x + Math.sin(round) * back,
		y: CIRCLE.y + Math.cos(round) * back,
		z: HIGH,
		tall: mix(FROM.tall, TO.tall, u),
	};
};

type TipLook = {
	// Which way in, when the ball is tipped, and where the man it goes to has
	// it.
	round: number;
	toss: number;
	tipped: number;
	won: Pt;
};

// A moment of it: the two who jump for it, and everybody else out there -
// the official with them, the ball in his hands or not.
type Look = { share: number; them: Pt[]; men: Pt[]; held: boolean };

// How much of the two of them is hidden, and of the ball, and how much
// stands right by the lens, going in from `round`.
const costOf = (round: number, seen: Look[]): number => {
	let cost = ASKEW * (1 - Math.cos(round));
	for (const { share, them, men, held } of seen) {
		const lens = lensAt(round, share);
		const fx = -Math.sin(round);
		const fy = -Math.cos(round);
		// (Out along the way it looks, and across it as a share of that.)
		const place = (p: Pt) => {
			const dx = p.x - lens.x;
			const dy = p.y - lens.y;
			const out = dx * fx + dy * fy;
			return { out, over: (dx * fy - dy * fx) / Math.max(0.5, out) };
		};
		const others = men.map(place);
		// (How much of what is at `p`, so wide, somebody is in front of.)
		const hidden = (p: Pt, wide: number): number => {
			const q = place(p);
			let most = 0;
			for (const him of others) {
				if (him.out > 0.5 && him.out < q.out - 1) {
					const clear = (MAN / him.out + wide / q.out) / 2;
					most = Math.max(most, 1 - Math.abs(him.over - q.over) / clear);
				}
			}
			return most;
		};
		const hid = them.map((p) => hidden(p, MAN)).sort((a, b) => a - b);
		cost +=
			share *
			(BEST_HID * (hid[0] ?? 0) +
				OTHER_HID * (hid[1] ?? 0) +
				(held ? BALL_HID * hidden(CIRCLE, 2 * BALL_R) : 0));
		for (const p of men) {
			const near = Math.hypot(p.x - lens.x, p.y - lens.y);
			cost += Math.max(0, BY - near) * 2 * share;
		}
	}
	return cost;
};

const looks = new WeakMap<ArenaShot, TipLook>();
const lookOf = (tl: CourtTimeline, s: ArenaShot): TipLook => {
	const had = looks.get(s);
	if (had) {
		return had;
	}
	const toss = tl.fx.find((f) => f.kind === "toss" && f.t >= s.t0)?.t ?? s.t1;
	const jumpers: number[] = [];
	const rest: number[] = [];
	for (const tr of tl.tracks.values()) {
		if (tr.acts.some((a) => a.anim === "tip" && a.t0 < s.t1)) {
			jumpers.push(tr.pid);
		} else if (tr.shown.some(([t, on]) => on && t <= toss)) {
			rest.push(tr.pid);
		}
	}
	const at = (t: number, share: number, held: boolean): Look => ({
		share,
		them: jumpers.map((pid) => whereIs(tl, pid, t)),
		men: [
			// (Halfway out of there by the top of it.)
			held ? TOSS : halfway(TOSS, tossedOut(tl, toss)),
			...rest.map((pid) => whereIs(tl, pid, t)),
		],
		held,
	});
	const seen = [
		...LOOKS.map((share) => at(mix(s.t0, toss - SET_MS, share), share, true)),
		at(toss + APEX_MS, 1, false),
	];
	let round = 0;
	let least = Infinity;
	for (let deg = -ROUND; deg <= ROUND; deg += ROUND_STEP) {
		const cost = costOf(deg * DEG, seen);
		if (cost < least) {
			least = cost;
			round = deg * DEG;
		}
	}
	const look = {
		round,
		toss,
		tipped: tl.beats[0]?.actionStart ?? toss,
		won: ballSpot(tl, s.t1),
	};
	looks.set(s, look);
	return look;
};

// The picture at t, through the tip's shot `s`: where the lens is, and what
// it is on.
export const tipView = (
	tl: CourtTimeline,
	s: ArenaShot,
	t: number,
	narrow: boolean,
): { at: Pt3; shot: Shot } => {
	const { round, toss, tipped, won } = lookOf(tl, s);
	const { tall, ...at } = lensAt(
		round,
		(t - s.t0) / Math.max(1, toss - SET_MS - s.t0),
	);
	const over = OVER * ease((t - tipped) / OVER_MS);
	const x = mix(CIRCLE.x, won.x, over);
	const y = mix(CIRCLE.y, won.y, over);
	// (Turned, not zoomed: as wide for how far off it looks.)
	const far =
		Math.hypot(x - at.x, y - at.y) /
		Math.hypot(CIRCLE.x - at.x, CIRCLE.y - at.y);
	return {
		at,
		shot: {
			x,
			y,
			z: HIGH,
			width: tall * (narrow ? WIDE.narrow : WIDE.wide) * far,
			sit: SIT,
		},
	};
};
