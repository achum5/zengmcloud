// A MAN STROLLING. The ball dead - the game over, a whistle, a timeout - a
// man on his way somewhere just walks there: up straight, on all but
// straight legs, his feet near one line under him, heel down first and off
// his toes, his arms let hang and swing. What men's bodies do going slowly
// with the ball in play (see bearing.ts, learned off plays) is another
// thing altogether - down in his legs, chest over them, feet wide, hands out
// ready - and walked the length of the floor so after the horn, he creeps.
//
// This is how people walk, as gait labs have measured it (Winter 1991,
// Perry & Burnfield 2010, and the men about the floor between plays on
// broadcast film for how they stand and what their arms do), worked out from
// his own steps, whatever they are: every one as long, as slow, as far round
// a turn as he takes it. His legs still reach for his steps (see poses.ts
// reachFeet): here is how high his hips ride over them, and the rest of him.

import { LEG, type SAYS } from "./bearing.ts";

type Says = (typeof SAYS)[number];

// ONE FOOT, THROUGH A STEP: how far off the floor what it turns on is - its
// toes, its heel up; its heel, its toes up - feet, and how far its heel is
// up over its toes (degrees; its toes up over its heel, under 0), at every
// tenth of the way through. Off the ends of his toes, folded up behind him,
// by an inch off the floor and out, toes up, onto his heel. (At STEP_PACE
// feet a second: slower, that much less.)
const UP = [0, 0.05, 0.09, 0.1, 0.09, 0.07, 0.06, 0.06, 0.06, 0.035, 0];
const HEEL = [27, 36, 39, 35, 26, 15, 4, -7, -15, -19, -18];
const STEP_PACE = 4.5;
const LEAST = 0.45;
const sized = (pace: number): number =>
	Math.min(1.1, LEAST + ((1 - LEAST) * pace) / STEP_PACE);
const read = (keys: readonly number[], u: number): number => {
	const x = Math.min(1, Math.max(0, u)) * 10;
	const j = Math.min(9, Math.floor(x));
	const f = x - j;
	const p0 = keys[Math.max(0, j - 1)]!;
	const p1 = keys[j]!;
	const p2 = keys[j + 1]!;
	const p3 = keys[Math.min(10, j + 2)]!;
	return (
		p1 +
		0.5 *
			f *
			(p2 -
				p0 +
				f * (2 * p0 - 5 * p1 + 4 * p2 - p3 + f * (3 * (p1 - p2) + p3 - p0)))
	);
};
export const strollUp = (pace: number, u: number): number =>
	Math.max(0, read(UP, u)) * sized(pace);
export const strollHeel = (pace: number, u: number): number =>
	read(HEEL, u) * sized(pace);
// And down on the floor, `since` it came down and `until` it goes up (ms),
// after a step at one pace and into one at another: down onto his heel, flat
// within FLAT, and his heel up again over the last PUSH of it - slowly at
// first, as he comes on over it. (No more than half the time it is down,
// either.)
const FLAT = 130;
const PUSH = 330;
const smooth = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
export const strollRoll = (
	since: number,
	until: number,
	came: number,
	goes: number,
): number => {
	const half = (since + until) / 2;
	const push = Math.min(PUSH, half);
	const x = Math.min(1, Math.max(0, 1 - until / push));
	return (
		strollHeel(came, 1) * (1 - smooth(since / Math.min(FLAT, half))) +
		strollHeel(goes, 0) * x * x
	);
};

// HOW HIGH HIS HIPS RIDE: over the foot he is on, his leg as straight as a
// walking man's - all but straight as his heel comes down, his knee giving
// GIVE degrees as his weight comes onto it, nearly straight again as he
// comes over it - and from the one foot to the other as his weight goes
// over (OVER ms of it). Up and over each step, but not as far as on a stiff
// leg: he rolls over his foot, heel to toe, and his hips swing on with each
// leg - which has his step only so much of its length (ROCKS).
const KNEE = 4;
const GIVE = 11;
const OVER = 140;
const ROCKS = 0.7;
const HALF = LEG / 2;
const reach = (knee: number): number =>
	HALF * Math.sqrt(2 + 2 * Math.cos((knee * Math.PI) / 180));

// His feet, each: how far in front of his hips (feet, a man with legs LEG
// long), how long it has been down and has still to go (ms; under 0, it is
// up), and which way it points from the way he faces (radians, to his left).
export type StrollFoot = {
	ahead: number;
	since: number;
	until: number;
	yaw: number;
};
// Where he has them, right and left, into `out` by SAYS' names. `unit`: his
// own way of it, numbers from 0 to 1 (see STROLL_OWN).
export const STROLL_OWN = 6;
export type Stroll = Record<Says, number>;
const ARM = 7;
const ARM_MOST = 21;
// (Degrees, each foot side on to him.)
const ASIDE = 17;
// (His hips' line over the foot he is on, that hip up, the other let down
// with the leg it swings; his shoulders' the other way, the two of them a
// little over that foot: degrees, all of his weight on the one.)
const HIP_UP = 2.4;
const OVER_FOOT = 1;
const RIBS_BACK = 0.6;
export const strolls = (
	feet: readonly [StrollFoot, StrollFoot],
	// His hip joint, his foot flat under it: how high his ankle is.
	ankle: number,
	unit: (k: number) => number,
	out: Stroll,
): void => {
	let h = 0;
	let on = 0;
	let right = 0;
	for (const x of feet) {
		if (x.since < 0 || x.until < 0) {
			continue;
		}
		const w = smooth(x.since / OVER) * smooth(x.until / OVER) + 1e-4;
		// (Giving under him, most of it by a seventh of a second on.)
		const g = Math.min(1, x.since / 420);
		const give = GIVE * Math.sin(Math.PI * Math.sqrt(g)) ** 2;
		const d = reach(KNEE + give);
		const f = Math.min(1.6, Math.abs(x.ahead) * ROCKS);
		h += w * Math.sqrt(d * d - f * f);
		on += w;
		right += x === feet[0] ? w : -w;
	}
	const up = on > 0 ? h / on : reach(KNEE + GIVE);
	// (Which leg is out in front, and how far: his right, over 0. His arms go
	// against them, his hips with them, his shoulders back the other way.)
	const x = Math.max(-3, Math.min(3, feet[0].ahead - feet[1].ahead));
	const swing = ARM * (0.65 + 0.7 * unit(0)) * x;
	const arm = ARM_MOST * Math.tanh(swing / ARM_MOST);
	const bent = 14 + 16 * unit(1);
	const out0 = 5 + 5 * unit(2);
	// (Turning, his hips between his feet, some of the way - none of it for a
	// foot stepping right round behind him, whichever side of behind it is.)
	const aside = (Math.sin(feet[0].yaw) + Math.sin(feet[1].yaw)) * ASIDE;
	out.legs = aside + 1.8 * x;
	out.lean = 1.5 + 4 * unit(3);
	out.twist = -1.6 * x;
	// (How much more of him is over his right foot than his left, -1 to 1.)
	const over = on > 0 ? right / on : 0;
	out.tilt = -OVER_FOOT * over;
	out.hipTilt = HIP_UP * over;
	out.sideBend = -RIBS_BACK * over;
	out.hipN = 0;
	out.kneeN = 0;
	out.hipF = 0;
	out.kneeF = 0;
	out.wideN = 0;
	out.wideF = 0;
	out.spinN = 0;
	out.spinF = 0;
	out.toeN = 0;
	out.toeF = 0;
	// (Hung a little back of straight down, as they are on film: 5 degrees
	// in front of him to 25 behind. An elbow gives more as it comes forward.)
	const hang = -9 + 5 * unit(4);
	out.shN = hang - arm;
	out.shF = hang + arm;
	out.elN = bent - 0.35 * arm;
	out.elF = bent + 0.35 * arm;
	out.abN = out0;
	out.abF = out0;
	out.wrN = -4 + 8 * unit(5);
	out.wrF = -4 + 8 * unit(5);
	out.elbowN = 0;
	out.elbowF = 0;
	out.hips = ankle + up;
};
