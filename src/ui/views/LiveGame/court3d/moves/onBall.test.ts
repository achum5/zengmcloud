import { expect, test } from "vitest";
import {
	HANDS_SAYS,
	type HandsTold,
	handsPick,
	onBallHands,
} from "./onBall.ts";

const unitOf = (pid: number, i: number) => (k: number) => {
	const x = Math.sin((pid + 0.37 * i) * 12.9898 + k * 78.233) * 43758.5453;
	return x - Math.floor(x);
};
const saysOf = (
	told: HandsTold,
	pid: number,
	i: number,
	e = 0,
): Float32Array => {
	const out = new Float32Array(HANDS_SAYS);
	onBallHands(
		told,
		handsPick(unitOf(pid, 1000)),
		handsPick(unitOf(pid, i)),
		handsPick(unitOf(pid, i + 1)),
		e,
		out,
	);
	return out;
};
// How far in front of his shoulder a hand is (feet: a typical man's arm).
const ahead = (q: Float32Array, arm: 0 | 1): number => {
	const up = (q[arm * 4]! * Math.PI) / 180;
	const el = (q[arm * 4 + 1]! * Math.PI) / 180;
	return Math.sin(up) + 0.9 * Math.sin(up + el);
};
const EACH = Array.from({ length: 400 }, (_, i) => i);
const mean = (list: readonly number[]) =>
	list.reduce((a, b) => a + b, 0) / list.length;

test("a hand out at a man he is up on, more than at one further off", () => {
	const out = (d: number) =>
		mean(
			EACH.map((i) => {
				const q = saysOf([d, 0, 0, 0, 0], i % 20, i);
				return Math.max(ahead(q, 0), ahead(q, 1)) > 1.2 ? 1 : 0;
			}),
		);
	expect(out(3)).toBeGreaterThan(0.35);
	expect(out(3)).toBeGreaterThan(out(8) + 0.1);
});

test("what one hand does with the ball on one side, the other does with it on the other", () => {
	const at = (side: number) => {
		const all = EACH.map((i) =>
			saysOf([4, side, side, 0, 2 * side], i % 20, i),
		);
		return [
			mean(all.map((q) => ahead(q, 0))),
			mean(all.map((q) => ahead(q, 1))),
		] as const;
	};
	const [r, l] = at(1);
	const [r2, l2] = at(-1);
	expect(r).toBeCloseTo(l2, 0);
	expect(l).toBeCloseTo(r2, 0);
});

test("men do not all do the same, nor one man the same all night", () => {
	const spread = (list: Float32Array[]) => {
		const h = list.map((q) => ahead(q, 0));
		const m = mean(h);
		return Math.sqrt(mean(h.map((v) => (v - m) ** 2)));
	};
	const told: HandsTold = [4.5, 0, 0.5, 0, 0];
	expect(spread(EACH.map((pid) => saysOf(told, pid, 3)))).toBeGreaterThan(0.3);
	expect(spread(EACH.map((i) => saysOf(told, 5, i)))).toBeGreaterThan(0.2);
});

test("no arm put where no man on film had one, however he is told to go", () => {
	for (const i of EACH) {
		const u = unitOf(i, 7);
		const q = saysOf(
			[u(1) * 20 - 10, u(2) * 20 - 10, u(3) * 4 - 2, u(4) * 60 - 30, u(5) * 60],
			i,
			i,
			u(6),
		);
		for (const arm of [0, 4]) {
			expect(q[arm + 1]!).toBeGreaterThan(-1);
			expect(q[arm + 1]!).toBeLessThan(150);
			expect(Math.abs(q[arm + 2]!)).toBeLessThan(110);
		}
	}
});
