import { assert, test } from "vitest";
import { moveSums, type Frame, type MoveSums } from "./scoreSums.ts";

// Moves like the nets': four tenths of a run each, a little further each one.
const K = 256;
let seed = 7;
const rnd = () => {
	seed = (Math.imul(seed, 1664525) + 1013904223) | 0;
	return (seed >>> 0) / 4294967296;
};
const between = (a: number, b: number) => a + (b - a) * rnd();
const C4 = new Float32Array(K * 8);
for (let k = 1; k < K; k++) {
	const way = between(-Math.PI, Math.PI);
	const pace = between(0, 2.4);
	for (let d = 0; d < 4; d++) {
		C4[k * 8 + 2 * d] = Math.cos(way) * pace * (d + 1) + between(-0.1, 0.1);
		C4[k * 8 + 2 * d + 1] = Math.sin(way) * pace * (d + 1) + between(-0.1, 0.1);
	}
}
const tab = Array.from({ length: 25 }, (_, i) => -6 + i / 4);

// Everything asked of the moves, one thing after another, as a play asks it.
const asks: ((m: MoveSums, f: Frame, v: number[]) => void)[] = [
	(m, _, v) => m.lean(4, v[0]! - 0.5, v[1]! - 0.5),
	(m, _, v) => m.legs(v[0]! - 0.5),
	(m, f, v) =>
		m.band(
			1 + Math.floor(v[0]! * 4),
			f,
			f.x0 + v[1]! * 20 - 10,
			f.y0 + v[2]! * 20 - 10,
			v[3]! * 4,
			v[3]! * 4 + v[4]! * 3,
			1.5,
			2,
		),
	(m, f, v) => m.band(4, f, f.x0, f.y0, -Infinity, v[0]!, 1, 2),
	(m, f, v) => m.band(4, f, f.x0, f.y0, 3 + v[0]!, Infinity, 1, 2),
	(m, f, v) =>
		m.within(3, f, f.x0 + 5, f.y0, [0, v[0]! * 6, v[1]! * 5, v[2]! * 4], 2),
	(m) => m.near(1, 2, 3, 0.5, 2, 0.3),
	(m, f) => m.bounds(f, 0.6),
	(m, _, v) => m.going([v[0]!, v[1]!, v[2]! * 2, v[3]! * 2], 0.7),
];

test("four at a time, the scoring's sums are the plain ones to the bit", () => {
	const a = moveSums(C4, K);
	const b = moveSums(C4, K, { simd: false });
	const lg = new Float32Array(K);
	const same = (what: string) => {
		for (const row of ["l", "pairs", "near2", "ballNear2", "keep"] as const) {
			for (let k = 0; k < K; k++) {
				if (!Object.is(a[row][k], b[row][k])) {
					assert.fail(`${what}: ${row}[${k}] ${a[row][k]} ${b[row][k]}`);
				}
			}
		}
	};
	const picked = new Set<number>();
	for (let go = 0; go < 400; go++) {
		const way = between(-4, 4);
		const f: Frame = {
			x0: go % 5 === 0 ? between(0, 2) : between(0, 47),
			y0: go % 7 === 0 ? between(48, 50) : between(0, 50),
			c: Math.cos(way),
			s: Math.sin(way),
		};
		for (let k = 0; k < K; k++) {
			lg[k] = between(-12, 4);
		}
		const men = Array.from({ length: 4 }, () => [
			1 + Math.floor(rnd() * 4),
			between(-9, 9),
			between(-9, 9),
		]);
		const drift = go % 3 === 0 ? between(0, 4) : Infinity;
		const held = Array.from({ length: K }, () => between(-1, 1));
		const nums = asks.map(() => Array.from({ length: 5 }, rnd));
		const r = go === 0 ? 0 : rnd();
		const near: number[] = [];
		for (const m of [a, b]) {
			m.pairs.fill(0);
			m.near2.fill(Infinity);
			m.ballNear2.fill(drift);
			m.keep.set(held);
			for (const [d, x, y] of men as [number, number, number][]) {
				m.bodies(d, x, y);
				m.held(d, x, y, 3);
				m.pairsNear(d, x, y, 6, 0.25, tab);
				near.push(m.ball(d, x, y, 1.5, -2));
			}
			m.zone(f, 10, 19, 25, 7, 14, -Infinity, 25, 1, 0.8);
			m.zone(f, -Infinity, 10, 25, -Infinity, 7, -Infinity, Infinity, 1, 0.8);
			m.apart(4, f, f.x0 + 2, f.y0 - 1, 3, 0.4);
			m.net(lg, 0.7);
		}
		assert.deepEqual(near.slice(0, 4), near.slice(4));
		same("net");
		for (const [n, ask] of asks.entries()) {
			ask(a, f, nums[n]!);
			ask(b, f, nums[n]!);
			same(`${n}`);
		}
		const one = a.pick(r);
		assert.strictEqual(one, b.pick(r));
		picked.add(one);
	}
	assert(picked.size > 50, `${picked.size} different moves`);
});

test("a move is drawn as often as exp of its score", () => {
	const m = moveSums(C4, K);
	const lg = Float32Array.from({ length: K }, () => between(-9, 2));
	m.pairs.fill(0);
	m.net(lg, 1);
	const all = lg.reduce((s, v) => s + Math.exp(v), 0);
	const n = 40_000;
	const got = new Int32Array(K);
	for (let i = 0; i < n; i++) {
		got[m.pick((i + 0.5) / n)]! += 1;
	}
	for (let k = 0; k < K; k++) {
		assert.approximately(got[k]! / n, Math.exp(lg[k]!) / all, 2 / n);
	}
	// (One far below the rest, never - and with nothing else, always.)
	m.l.fill(-1000);
	m.l[77] = -900;
	for (const r of [0, 0.5, 0.999999]) {
		assert.strictEqual(m.pick(r), 77);
	}
});
