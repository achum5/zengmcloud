import type { ArmPose } from "./evaluate.ts";
import type { Hand } from "./geometry.ts";
import type { Signal } from "./signals.ts";
import { hash01 } from "./stepper.ts";

// THE SHAPE OF AN ARM SAYING SOMETHING (see signals.ts for who says what,
// and when). Off the 2025 Cup final: hardly ever a straight arm - half bent,
// the elbow down, the hand between his waist and his chin, out and back in
// under a second; "hand up" is his elbow at his shoulder and his forearm up,
// all the way overhead only from a long way off. Each man has his own size
// of it, and no two of one man's are quite the same.

type Arm = { sh: number; el: number; ab: number; wr: number };

const DEG = 180 / Math.PI;
// His hand out from his shoulder: `out` round to that arm's side from
// straight ahead and `up` from level (degrees), so much of his arm's length
// away - his elbow hanging under it, as bent as that takes.
export const handOut = (
	out: number,
	up: number,
	far: number,
	wr: number,
): Arm => {
	const level = far * Math.cos(up / DEG);
	const s = Math.max(-0.95, Math.min(0.95, level * Math.sin(out / DEG)));
	const c = Math.sqrt(1 - s * s);
	const f = Math.max(0.02, (level * Math.cos(out / DEG)) / c);
	const u = (far * Math.sin(up / DEG)) / c;
	const el = 2 * Math.acos(Math.min(0.995, Math.hypot(f, u)));
	return { sh: (Math.atan2(f, -u) - el / 2) * DEG, el: el * DEG, ab: Math.asin(s) * DEG, wr };
};

// Up in so long, down in so long (ms) - or, a quick one, this share of it.
const UP_MS = 170;
const DOWN_MS = 260;
const smooth = (u: number) => {
	const v = u <= 0 ? 0 : u >= 1 ? 1 : u;
	return v * v * (3 - 2 * v);
};
const within = (v: number, a: number, b: number) =>
	Math.max(a, Math.min(b, v));

export const signalArm = (
	say: Signal,
	pid: number,
	t0: number,
	// How long into it, and how long it is, ms.
	ms: number,
	long: number,
	// The arm on the side of what it is about - and which way that is from the
	// way he faces, his right positive, and how far (degrees, feet).
	hand: Hand,
	side: number,
	far: number,
	// (The other arm his to use too - and what it is about.)
	both: boolean,
	side2: number,
): ArmPose | undefined => {
	const w =
		smooth(ms / Math.min(UP_MS, long * 0.35)) *
		smooth((long - ms) / Math.min(DOWN_MS, long * 0.4));
	if (w <= 0.02) {
		return undefined;
	}
	const key = Math.round(t0);
	const own = hash01(pid * 3 + 1, 5);
	const now = hash01(pid + 21, key);
	// How big he makes it: -1 to 1.
	const big = own * 1.2 + now * 0.8 - 1;
	const out = hand === "R" ? side : -side;
	const beat = (hz: number) => Math.sin((ms / 1000) * hz * 2 * Math.PI);
	const arm = (a: Arm, more: Partial<ArmPose> = {}): ArmPose => ({
		hand,
		...a,
		w,
		...more,
	});
	if (say === "point") {
		// (Jabbed at once or twice, as he says it.)
		const jab = Math.max(0, beat(now < 0.5 ? 1.7 : 2.6));
		return arm(
			handOut(
				within(out, -35, 100),
				within(far * 0.7, 0, 18) - 20 + 7 * big + 3 * jab,
				within(0.76 + 0.09 * big + 0.09 * jab, 0.55, 0.96),
				4,
			),
			{ point: true, yell: 0.4 * jab },
		);
	}
	if (say === "hand") {
		// (Straight up only for a man a long way off.)
		const high = within((far - 24) / 16, 0, 1) * (0.5 + 0.5 * now);
		const pump = 5 * beat(2.2);
		return arm(
			{
				// (Out beside his head, or up in front of him with the elbow
				// lower: his own way, and the moment's.)
				sh: 70 + 24 * own + 14 * now + 52 * high + pump,
				el: 98 - 22 * now - 62 * high - pump,
				ab: 10 + 16 * own + 20 * hash01(pid + 4, key),
				wr: 6,
			},
			{ grip: "target", yell: 0.25 + 0.25 * high },
		);
	}
	if (say === "show") {
		const lift = 6 * big + 4 * beat(1.1);
		const mine = handOut(14 + 10 * now, lift, 0.6 + 0.05 * big, 26);
		return arm(mine, {
			grip: "target",
			...(both
				? {
						other: {
							...handOut(12 + 8 * own, lift - 14, 0.56, 26),
							w: 1,
							grip: "target" as const,
						},
					}
				: {}),
		});
	}
	if (say === "seal") {
		// (The arm away from his man up for it, the other elbow out, feeling
		// for him.)
		return arm(
			{ sh: 104 + 10 * big + 4 * beat(1.4), el: 58, ab: 34, wr: 8 },
			{
				grip: "target",
				yell: 0.2,
				...(both
					? { other: { sh: 14, el: 82, ab: 46, wr: 0, w: 0.8 } }
					: {}),
			},
		);
	}
	if (say === "guide") {
		const jab = Math.max(0, beat(1.5));
		const finger = now < 0.6;
		return arm(
			handOut(within(out, -10, 95), -22 + 6 * big, 0.74 + 0.08 * big, 6),
			{
				...(finger ? { point: true } : {}),
				yell: 0.35 * jab,
				...(both
					? {
							other: {
								...handOut(
									within(hand === "R" ? -side2 : side2, -20, 95),
									-14 + 5 * jab,
									0.68 + 0.08 * big + 0.05 * jab,
									6,
								),
								w: 1,
								...(finger ? {} : { point: true as const }),
							},
						}
					: {}),
			},
		);
	}
	if (say === "wave") {
		// (Come on: his forearm drawn in to him, twice or so.)
		const pull = 0.5 + 0.5 * beat(2.1);
		return arm(
			{
				sh: 50 + 8 * big,
				el: 42 + 52 * pull,
				ab: within(out, 0, 58),
				wr: 20 * pull,
			},
			{ yell: 0.2 },
		);
	}
	if (say === "sweep") {
		// (On through: his hand taken across, the way he is to go.)
		const u = smooth(ms / long);
		return arm(
			handOut(
				within(out, -10, 70) - 40 + 62 * u,
				-16 + 6 * big,
				0.74 + 0.08 * big,
				10,
			),
			{ yell: 0.25 },
		);
	}
	if (say === "settle") {
		// (Palm down, patted: easy.)
		return arm({ sh: 44 + 6 * big + 6 * beat(2.3), el: 40, ab: 18, wr: 30 });
	}
	// The play: a fist, a finger or three of them up by his head.
	const kind = Math.floor(now * 3);
	return arm(
		{ sh: 112 + 14 * big, el: 62 - 8 * big, ab: 24, wr: 0 },
		{
			...(kind === 0
				? { grip: "fist" }
				: kind === 1
					? { point: true }
					: { grip: "three" }),
			yell: 0.35 * Math.max(0, beat(1.3)),
		},
	);
};
