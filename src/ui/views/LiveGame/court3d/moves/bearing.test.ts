import { expect, test } from "vitest";
import {
	bearing,
	bearingAWhile,
	bearingOwn,
	PATH_AT,
	SAYS,
	stoodAt,
	tellFoot,
	tellHoop,
	tellLow,
	tellPath,
	TOLD,
	WHILE,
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
const middling = bearingOwn((k) => (k % 2 === 0 ? 1 : 0));
const goingSo = (...how: Parameters<typeof toldSo>): Float32Array => {
	const out = new Float32Array(SAYS.length);
	bearing(toldSo(...how), middling, out);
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

// (What a man does of his own - see bearingOwn and bearingAWhile - goes no
// further than men on film do, and no quicker: film's upper arms out from
// their sides 10 to 12 degrees either way of the middle, both held wide 1 to
// 2% of the time. It had them out half as far again, a new way of it every
// .8 s: arms flung about, a chest pumping, for no reason anybody could see.)
test("a man's own carriage is as wide as men's on film, and changes as slowly", () => {
	let seed = 7;
	const unit = () => {
		seed = (seed * 16807) % 2147483647;
		return seed / 2147483647;
	};
	const told = toldSo(3, 0, 0.3);
	const out = new Float32Array(SAYS.length);
	const abs: number[] = [];
	const leans: number[] = [];
	let wide = 0;
	const men = 1500;
	for (let i = 0; i < men; i++) {
		const own = bearingOwn(unit);
		const was = bearingAWhile(unit);
		const next = bearingAWhile(unit);
		// Half way from the one to the next, and a third of a second on.
		const at = (u: number) => {
			const e = u * u * (3 - 2 * u);
			bearing(
				told,
				own.map((v, k) => v + was[k]! + (next[k]! - was[k]!) * e),
				out,
			);
			return out;
		};
		const u = unit();
		const now = at(u);
		const lean = says(now, "lean");
		const n = says(now, "abN");
		const f = says(now, "abF");
		abs.push(n, f);
		wide += n > 25 && f > 25 ? 1 : 0;
		leans.push(says(at(Math.min(1, u + 333 / WHILE)), "lean") - lean);
	}
	const mean = (a: number[]) => a.reduce((x, y) => x + y, 0) / a.length;
	const spread = (a: number[]) => {
		const m = mean(a);
		return Math.sqrt(mean(a.map((v) => (v - m) ** 2)));
	};
	expect(spread(abs)).toBeGreaterThan(6);
	expect(spread(abs)).toBeLessThan(13);
	expect(wide / men).toBeLessThan(0.05);
	// (By his own carriage alone, his steps and pace the same.)
	expect(leans.filter((d) => Math.abs(d) > 12).length / men).toBeLessThan(0.03);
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
