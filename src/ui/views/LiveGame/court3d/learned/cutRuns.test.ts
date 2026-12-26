// Mates go in at the rim off the ball as NBA men did, all of the way
// (cutRuns.ts), and the engine keeps them doing it.
import { beforeAll, expect, test } from "vitest";
import {
	CUT_FROM,
	type CutPlace,
	cutAt,
	cutFrom,
	cutPlace,
	cutTo,
	cutWays,
	offFrom,
	setsOff,
} from "./cutRuns.ts";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

const RIM = { x: 5.25, y: 25 };
const far = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

test("a run read back is a man's: smooth, no faster than one goes, and in at the rim", () => {
	for (let i = 0; i < cutWays(); i++) {
		let was = cutAt(i, 0, { x: 0, y: 0 });
		expect(Math.hypot(was.x, was.y)).toBeGreaterThan(CUT_FROM - 2);
		let near = Infinity;
		for (let t = 1; t <= 24; t++) {
			const q = cutAt(i, t, { x: 0, y: 0 });
			expect(far(q, was)).toBeLessThan(2.8);
			near = Math.min(near, Math.hypot(q.x, q.y));
			was = q;
		}
		expect(near).toBeLessThan(8.5);
	}
});

test("he takes one up from where he is, on either side, and is taken in by it", () => {
	const ball = () => ({ x: 24, y: 25 });
	for (const [P, V] of [
		[
			{ x: 20, y: 38 },
			{ x: -3, y: -3 },
		],
		[
			{ x: 20, y: 12 },
			{ x: -3, y: 3 },
		],
		[
			{ x: 17, y: 41 },
			{ x: 0, y: 0 },
		],
	] as const) {
		for (const u of [0.1, 0.5, 0.9]) {
			const on = cutFrom(40, P, V, ball, RIM, u)!;
			// (There now; and no jump on the way.)
			expect(cutTo(on, 40, 0, P, RIM)).toEqual({
				x: expect.closeTo(P.x, 6),
				y: expect.closeTo(P.y, 6),
			});
			let at: { x: number; y: number } = P;
			for (let t = 40; ; t++) {
				const to = cutTo(on, t, 1, at, RIM);
				if (typeof to === "string") {
					expect(to).toBe("over");
					break;
				}
				expect(far(to, at)).toBeLessThan(3.2);
				at = to;
			}
			expect(far(at, RIM)).toBeLessThan(far(P, RIM));
			// (Knocked off it, he is told so.)
			expect(cutTo(on, 42, 4, { x: P.x + 9, y: P.y }, RIM)).toBe("lost");
			// (The other side of the floor is the same run turned over.)
			const over = cutFrom(
				40,
				{ x: P.x, y: 50 - P.y },
				{ x: V.x, y: -V.y },
				ball,
				RIM,
				u,
			)!;
			expect(over.run).toBe(on.run);
		}
	}
});

test("he goes in round the man with it, not into him", () => {
	const P = { x: 22, y: 38 };
	// (The ball driven in across his way.)
	const ball = (ahead: number) => ({
		x: 20 - ahead * 0.8,
		y: 36 - ahead * 0.8,
	});
	let near = 0;
	for (let u = 0.05; u < 1; u += 0.1) {
		const on = cutFrom(40, P, { x: -3, y: -3 }, ball, RIM, u);
		if (on) {
			const at = cutTo(on, 40, 8, P, RIM);
			if (typeof at !== "string" && far(at, ball(8)) < 4) {
				near++;
			}
		}
	}
	expect(near).toBeLessThan(3);
});

test("stood still, he is off at once", () => {
	const P = { x: 17, y: 36 };
	const ball = (ahead: number) => ({ x: 24 - ahead * 0.8, y: 22 });
	let went = 0;
	let n = 0;
	for (let u = 0.05; u < 1; u += 0.1) {
		const on = cutFrom(40, P, { x: 0, y: 0 }, ball, RIM, u)!;
		went += far(P, RIM) - far(cutPlace(on, RIM, 48), RIM);
		n++;
	}
	// (NBA men from about there were 3.7 ft nearer 0.8 s on. Put on their ways
	// from before they set off, ours were 3.2.)
	expect(went / n).toBeGreaterThan(3.3);
});

test("off the screen he set he goes one whole way, the same on either side", () => {
	// (Set up top, the man it was for on his way down past it.)
	const S = { x: 30, y: 30 };
	const B = { x: 32, y: 27 };
	const V = { x: -8, y: -6 };
	const ball = (ahead: number) => ({
		x: B.x + (V.x * ahead) / 10,
		y: Math.max(14, B.y + (V.y * ahead) / 10),
	});
	const over = (p: { x: number; y: number }) => ({ x: p.x, y: 50 - p.y });
	const down = { x: V.x, y: -V.y };
	let nearer = 0;
	for (let u = 0.05; u < 1; u += 0.1) {
		const on = offFrom(40, 0, S, { x: 0, y: 0 }, S, B, V, 12, ball, RIM, u)!;
		expect(on.stay).toBeGreaterThanOrEqual(0);
		let at: { x: number; y: number } = S;
		for (let t = 40; ; t++) {
			const to = cutTo(on, t, 1, at, RIM);
			if (typeof to === "string") {
				expect(to).toBe("over");
				break;
			}
			expect(far(to, at)).toBeLessThan(3.2);
			at = to;
		}
		nearer += far(at, RIM) < far(S, RIM) - 6 ? 1 : 0;
		const turned = offFrom(
			40,
			0,
			over(S),
			{ x: 0, y: 0 },
			over(S),
			over(B),
			down,
			12,
			(ahead) => over(ball(ahead)),
			RIM,
			u,
		)!;
		expect(turned.run).toBe(on.run);
		expect(turned.stay).toBe(on.stay);
	}
	// (Most roll; not all of them.)
	expect(nearer).toBeGreaterThan(3);
});

test("with somewhere to be he goes off his screen on a way that has him there", () => {
	const S = { x: 30, y: 30 };
	const B = { x: 32, y: 27 };
	const V = { x: -8, y: -6 };
	const ball = (ahead: number) => ({
		x: B.x + (V.x * ahead) / 10,
		y: Math.max(14, B.y + (V.y * ahead) / 10),
	});
	// (Where he is 2 s on: his shot out on the floor, or in at the rim.)
	const ends = (to?: { x: number; y: number }) => {
		let sum = 0;
		for (let u = 0.05; u < 1; u += 0.1) {
			const on = offFrom(
				40,
				0,
				S,
				{ x: 0, y: 0 },
				S,
				B,
				V,
				12,
				ball,
				RIM,
				u,
				to && { ...to, due: 20 },
			)!;
			sum += far(cutPlace(on, RIM, 60), RIM) / 10;
		}
		return sum;
	};
	const out = ends({ x: 28, y: 38 });
	const inside = ends({ x: 9, y: 27 });
	expect(out).toBeGreaterThan(ends() + 3);
	expect(inside).toBeLessThan(ends() - 3);
});

test("he sets off when his man goes to help, off a screen, and on his way in already", () => {
	const at: CutPlace = {
		r: 15,
		wa: 45,
		vin: 0,
		vt: 0,
		rh: 14,
		hv: 9,
		rt: 9,
		left: 24,
		ang: 60,
		dh: 14,
		do: 5,
		db: 12,
		scr: 99,
		oth: 20,
	};
	for (const first of [false, true]) {
		const p = setsOff(at, first);
		expect(p).toBeGreaterThan(0);
		expect(p).toBeLessThan(1);
		expect(setsOff({ ...at, do: 12, db: 5 }, first)).toBeGreaterThan(p);
		expect(setsOff({ ...at, vin: -5 }, first)).toBeLessThan(p);
		expect(setsOff({ ...at, r: 26 }, first)).toBeLessThan(p);
	}
	expect(setsOff({ ...at, scr: 4 }, true)).toBeGreaterThan(setsOff(at, true));
	const odds = (p: number) => p / (1 - p);
	for (const first of [false, true]) {
		// (Out of the corner he hardly ever goes; from as far off the rim out
		// front he does.)
		const far = { ...at, r: 23.5 };
		expect(odds(setsOff({ ...far, wa: 88 }, first))).toBeLessThan(
			0.3 * odds(setsOff({ ...far, wa: 20 }, first)),
		);
		// (Nor with another of them in there, or as good as.)
		expect(setsOff({ ...at, oth: 5 }, first)).toBeLessThan(
			0.8 * setsOff({ ...at, oth: 24 }, first),
		);
		// (And where he is laid for the shot, he goes: in by the rim or not.)
		expect(odds(setsOff({ ...at, end: 5 }, first))).toBeGreaterThan(
			5 * odds(setsOff({ ...at, end: 24 }, first)),
		);
	}
	// (The first of them in there goes far sooner than a second.)
	expect(setsOff({ ...at, rt: 8, oth: 14 }, false)).toBeLessThan(
		0.3 * setsOff({ ...at, rt: 8, oth: 20 }, false),
	);
	// (And the ball on its way in, not staying out.)
	for (const first of [false, true]) {
		const out = { ...at, rh: 20 };
		expect(setsOff({ ...out, rt: 8 }, first)).toBeGreaterThan(
			1.5 * setsOff({ ...out, rt: 24 }, first),
		);
	}
	// (Going in as the ball starts in, he is on it: by the odds.)
	expect(odds(setsOff({ ...at, vin: 9 }, true))).toBeGreaterThan(
		10 * odds(setsOff(at, true)),
	);
});

// Of drives, how many had a mate 12 ft out or more go in to within 8 ft of the
// rim before the play was over.
const cutsBehind = (seeds: number) => {
	let drives = 0;
	let behind = 0;
	for (const [q, { start, result }] of cases.entries()) {
		if (result.kind !== "rim") {
			continue;
		}
		for (let seed = 1; seed <= seeds; seed++) {
			const { frames } = playLearned(N, start, result, q * 37 + seed);
			const out = (f: number, i: number) =>
				Math.hypot(
					frames[f]!.xy[2 * i]! - RIM.x,
					frames[f]!.xy[2 * i + 1]! - RIM.y,
				);
			// (The first time it is taken from 17 ft out to 11 in 2 s.)
			for (let f = 20; f < frames.length; f++) {
				const h = frames[f]!.holder;
				if (h < 0 || out(f, h) > 11) {
					continue;
				}
				let a = f;
				while (a > f - 20 && frames[a - 1]!.holder === h && out(a, h) < 17) {
					a--;
				}
				if (out(a, h) < 17) {
					continue;
				}
				drives++;
				const mates = start.men.flatMap((m, i) =>
					m.off && i !== h && out(a, i) >= 12 ? [i] : [],
				);
				const till = Math.min(frames.length, f + 15);
				if (
					mates.some((i) => {
						for (let g = a; g < till; g++) {
							if (out(g, i) <= 8) {
								return true;
							}
						}
						return false;
					})
				) {
					behind++;
				}
				break;
			}
		}
	}
	return { drives, share: behind / drives };
};

test("mates keep going in behind drives", () => {
	// (0.37 as this was written, 0.34 before it; the NBA is above both. 400
	// drives give it 0.024 either way, so this is a floor for a change that
	// takes the cuts away, not a measure: that is whole games, three lots of
	// eight or more, since one lot by itself runs 0.35 to 0.41 of the same
	// engine. Since mates keep both sides filled, 0.25 to 0.27 over 700;
	// 0.32 since they go by where the ball is headed.)
	const { drives, share } = cutsBehind(160);
	expect(drives).toBeGreaterThan(240);
	expect(share).toBeGreaterThan(0.26);
}, 480_000);
