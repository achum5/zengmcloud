import { expect, test } from "vitest";
import {
	bearing,
	bearingOwn,
	PATH_AT,
	SAYS,
	stoodAt,
	tellFoot,
	tellHoop,
	tellLow,
	tellPath,
	TOLD,
} from "./bearing.ts";

// A man going `f` ahead and `s` to his left (feet a second), his stride's
// round `u` through (0 to 1, his right foot down as it starts), as his feet
// would be for it.
// (`hoop` the way to the near hoop from the way he faces, radians: none near,
// left out.)
const toldSo = (
	f: number,
	s: number,
	u: number,
	turn = 0,
	hoop?: number,
): Float64Array => {
	const told = new Float64Array(TOLD);
	PATH_AT.forEach((ms, i) => {
		tellPath(told, i, f, s, (turn * ms) / 1000, 1);
	});
	const pace = Math.hypot(f, s);
	const round = pace < 1 ? 0 : 1 / Math.min(3, 0.9 + pace * 0.045);
	const down = Math.max(0.32, 0.6 - pace * 0.018);
	for (const foot of [0, 1] as const) {
		const side = foot === 0 ? -0.35 : 0.35;
		// (Where it is from him, `at` rounds through its own: down, back under
		// him; up, over to where it comes down next.)
		const spot = (at: number): [number, number] => {
			const w = at - Math.floor(at);
			const v = w < down ? 0 : (w - down) / (1 - down);
			const back = (w - down / 2 - v * v * (3 - 2 * v)) * round;
			return [-f * back, side - s * back];
		};
		const at = u + foot / 2;
		const w = at - Math.floor(at);
		const by = round > 0 ? 0.267 / round : 0;
		tellFoot(
			told,
			foot,
			round === 0
				? 0.5
				: w < down
					? stoodAt(w * round, (down - w) * round)
					: 1 + (w - down) / (1 - down),
			spot(at),
			spot(at - by),
			spot(at + by),
			0,
			1,
		);
	}
	const off = hoop === undefined ? 60 : 18;
	tellHoop(told, off * Math.cos(hoop ?? 0), off * Math.sin(hoop ?? 0), 0);
	tellLow(told, 0);
	return told;
};
const nothing = new Float32Array(SAYS.length);
const middling = bearingOwn((k) => (k % 2 === 0 ? 1 : 0));
const goingSo = (...how: Parameters<typeof toldSo>): Float32Array => {
	const out = new Float32Array(SAYS.length);
	bearing(toldSo(...how), middling, nothing, out);
	return out;
};
const says = (out: Float32Array, name: (typeof SAYS)[number]) =>
	out[SAYS.indexOf(name)]!;
const WAYS: [number, number][] = [
	[0, 0],
	[4, 0],
	[9, 0],
	[14, 0],
	[19, 0],
	[0, 7],
	[0, -7],
	[-5, 0],
];

test("a man told how he goes stands and bends as a body can", () => {
	for (const [f, s] of WAYS) {
		for (let u = 0; u < 1; u += 0.05) {
			const q = goingSo(f, s, u);
			for (const knee of ["kneeN", "kneeF"] as const) {
				expect(says(q, knee), `${f},${s} knee`).toBeGreaterThan(-3);
				expect(says(q, knee), `${f},${s} knee`).toBeLessThan(135);
			}
			for (const elbow of ["elN", "elF"] as const) {
				expect(says(q, elbow), `${f},${s} elbow`).toBeGreaterThan(-3);
				expect(says(q, elbow), `${f},${s} elbow`).toBeLessThan(150);
			}
			expect(says(q, "lean"), `${f},${s} lean`).toBeGreaterThan(-12);
			expect(says(q, "lean"), `${f},${s} lean`).toBeLessThan(55);
			expect(says(q, "hips"), `${f},${s} hips`).toBeGreaterThan(2.4);
			expect(says(q, "hips"), `${f},${s} hips`).toBeLessThan(3.5);
		}
	}
});

test("running, his arms and legs swing against each other, further the faster he goes", () => {
	const swing = (f: number) => {
		const arm: number[] = [];
		const leg: number[] = [];
		for (let u = 0; u < 1; u += 0.05) {
			const q = goingSo(f, 0, u);
			arm.push(says(q, "shN") - says(q, "shF"));
			leg.push(says(q, "hipN") - says(q, "hipF"));
		}
		const over = (a: number[]) => Math.max(...a) - Math.min(...a);
		const mean = (a: number[]) => a.reduce((x, y) => x + y, 0) / a.length;
		const am = mean(arm);
		const lm = mean(leg);
		const both = arm.reduce((x, a, i) => x + (a - am) * (leg[i]! - lm), 0);
		return { arm: over(arm), leg: over(leg), both };
	};
	const jog = swing(9);
	const run = swing(17);
	expect(jog.both).toBeLessThan(0);
	expect(run.both).toBeLessThan(0);
	expect(run.leg).toBeGreaterThan(jog.leg);
	expect(run.arm).toBeGreaterThan(30);
});

// (Film: the line across his hips some 5 degrees either way at a run, the hip
// of the foot he pushes off up and the other let down with the leg it reaches
// with; his chest some 3 either way, over the foot he is on, not after it.)
test("running, his hips tip with every step and his chest keeps over the foot he is on", () => {
	for (const f of [11, 15]) {
		let hipR = 0;
		let hipL = 0;
		let overR = 0;
		let overL = 0;
		const tip: number[] = [];
		const N = 40;
		for (let i = 0; i < N; i++) {
			const u = i / N;
			const q = goingSo(f, 0, u);
			tip.push(says(q, "hipTilt"));
			// (His right foot down from 0, his left from half way round.)
			if (u >= 0.25 && u < 0.45) {
				hipR += says(q, "hipTilt");
			} else if (u >= 0.75 && u < 0.95) {
				hipL += says(q, "hipTilt");
			}
			if (u >= 0.1 && u < 0.35) {
				overR += says(q, "tilt");
			} else if (u >= 0.6 && u < 0.85) {
				overL += says(q, "tilt");
			}
		}
		const swing = (Math.max(...tip) - Math.min(...tip)) / 2;
		expect(swing, `${f}: how far his hips tip`).toBeGreaterThan(2);
		expect(swing, `${f}: how far his hips tip`).toBeLessThan(11);
		expect(hipR, `${f}: the hip he pushes off is up`).toBeGreaterThan(hipL);
		expect(overL, `${f}: over the foot he is on`).toBeGreaterThan(overR);
	}
});

test("nothing he does jumps from one moment to the next", () => {
	for (const [f, s] of WAYS) {
		let was = goingSo(f, s, 0);
		for (let u = 0.01; u <= 1; u += 0.01) {
			const q = goingSo(f, s, u);
			for (const [i, name] of SAYS.entries()) {
				expect(Math.abs(q[i]! - was[i]!), `${f},${s} ${name}`).toBeLessThan(
					name === "hips" ? 0.08 : 14,
				);
			}
			was = q;
		}
	}
});

// (His own way of it, all game: film's upper arms out from their sides 10 to
// 12 degrees either way of the middle, what he does of his own as he goes - see
// pieces.ts - in that too.)
test("a man's own carriage is no wider than men's on film", () => {
	let seed = 7;
	const unit = () => {
		seed = (seed * 16807) % 2147483647;
		return seed / 2147483647;
	};
	const told = toldSo(3, 0, 0.3);
	const out = new Float32Array(SAYS.length);
	const abs: number[] = [];
	let wide = 0;
	const men = 1500;
	for (let i = 0; i < men; i++) {
		bearing(told, bearingOwn(unit), nothing, out);
		const n = says(out, "abN");
		const f = says(out, "abF");
		abs.push(n, f);
		wide += n > 25 && f > 25 ? 1 : 0;
	}
	const mean = (a: number[]) => a.reduce((x, y) => x + y, 0) / a.length;
	const m = mean(abs);
	const spread = Math.sqrt(mean(abs.map((v) => (v - m) ** 2)));
	expect(spread).toBeGreaterThan(3);
	expect(spread).toBeLessThan(12);
	expect(wide / men).toBeLessThan(0.05);
});

test("whatever more he does, he goes no further than men do", () => {
	const more = new Float32Array(SAYS.length);
	const out = new Float32Array(SAYS.length);
	for (const by of [-400, 400]) {
		more.fill(by);
		bearing(toldSo(9, 0, 0.3), middling, more, out);
		for (const elbow of ["elN", "elF"] as const) {
			expect(says(out, elbow)).toBeGreaterThan(-3);
			expect(says(out, elbow)).toBeLessThan(150);
		}
		expect(Math.abs(says(out, "lean"))).toBeLessThan(75);
	}
});

test("a man with his back to the hoop is bent further over than one facing it", () => {
	const lean = (f: number, s: number, hoop: number) => {
		let sum = 0;
		for (let u = 0; u < 1; u += 0.05) {
			sum += says(goingSo(f, s, u, 0, hoop), "lean") / 20;
		}
		return sum;
	};
	for (const [f, s] of [
		[0, 0],
		[0, 6],
		[0, -6],
		[9, 0],
	] as const) {
		expect(lean(f, s, Math.PI) - lean(f, s, 0), `${f},${s}`).toBeGreaterThan(2);
	}
});
