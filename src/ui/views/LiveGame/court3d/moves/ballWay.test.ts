import { expect, test } from "vitest";
import { ballWay, type Held } from "./ballWay.ts";

const looks = (held: Held) => {
	const out: { u: number; s: number; v: number }[] = [];
	for (let k = 0; k < 200; k++) {
		const long = 1200 + (k % 20) * 150;
		let was: { u: number; s: number } | undefined;
		for (let t = 0; t <= long; t += 1000 / 30) {
			const at = ballWay((k * 0.618) % 1, t, long, held);
			out.push({
				...at,
				v: was ? Math.hypot(at.u - was.u, at.s - was.s) * 30 : 0,
			});
			was = at;
		}
	}
	return out;
};
const part = (list: number[], q: number) =>
	list.toSorted((a, b) => a - b)[Math.floor(q * (list.length - 1))]!;

test.each(["near", "far"] as const)(
	"goes as in NBA men's hands (%s)",
	(held) => {
		const all = looks(held);
		const u = all.map((x) => x.u);
		// As often at his chest or over it as down at his hip.
		expect(part(u, 0.5)).toBeGreaterThan(3.5);
		expect(part(u, 0.5)).toBeLessThan(5);
		expect(part(u, 0.1)).toBeLessThan(3.6);
		expect(part(u, 0.9)).toBeGreaterThan(5.5);
		expect(Math.min(...u)).toBeGreaterThan(1.3);
		expect(Math.max(...u)).toBeLessThan(9);
		// Seldom still, and never there in a frame.
		const v = all.map((x) => x.v);
		expect(v.filter((x) => x < 0.7).length / v.length).toBeLessThan(0.35);
		expect(Math.max(...v)).toBeLessThan(24);
	},
);

test("held longer than anybody held it, it goes on", () => {
	let still = 0;
	let was = ballWay(0.5, 0, 12_000, "far");
	for (let t = 100; t <= 12_000; t += 100) {
		const at = ballWay(0.5, t, 12_000, "far");
		const by = Math.hypot(at.u - was.u, at.s - was.s);
		expect(by).toBeLessThan(2.4);
		still = by < 0.03 ? still + 1 : 0;
		expect(still).toBeLessThan(15);
		was = at;
	}
});

test("nobody on him, he just carries it: never up by his head", () => {
	const u = looks("easy").map((x) => x.u);
	expect(part(u, 0.5)).toBeGreaterThan(3.3);
	expect(part(u, 0.5)).toBeLessThan(4.6);
	expect(Math.max(...u)).toBeLessThan(5.8);
	// Hardly moving it: a foot a second at the middle.
	const v = looks("easy").map((x) => x.v);
	expect(part(v, 0.5)).toBeLessThan(1.6);
});
