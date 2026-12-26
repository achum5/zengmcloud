// The pass leads the man it is for (leadHim.ts), and the man who is to shoot is
// near his spot by then (shotKey.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { easeOn, leadFar, leadShot } from "./leadHim.ts";
import { type Nets, parseNets } from "./nets.ts";
import { SHOT_KEY, shotKey } from "./shotKey.ts";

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

test("the sooner he has it the nearer where he is going it is", () => {
	for (const pace of [0, 5, 12]) {
		for (const z of [-1, 0, 1]) {
			let was = 0;
			for (let T = 0.1; T <= 1.3; T += 0.1) {
				const far = leadFar(T, pace, z);
				expect(far).toBeGreaterThanOrEqual(was);
				was = far;
			}
		}
		expect(leadFar(0.6, pace, 1)).toBeGreaterThan(leadFar(0.6, pace, 0));
	}
	// (Going faster, it can be farther off; he eases on all the while.)
	expect(leadFar(0.6, 12, 0)).toBeGreaterThan(leadFar(0.6, 2, 0));
	expect(easeOn(1)).toBeGreaterThan(easeOn(0.5));
	expect(easeOn(1)).toBeLessThan(1);
	// (And a three no farther from where it is shot than a man gets back.)
	expect(leadShot(0.5, true)).toBeLessThan(2.5);
	expect(leadShot(1.2, true)).toBeLessThan(leadShot(1.2, false));
});

test("a second or two before his shot he is laid by where he shoots it", () => {
	for (const three of [false, true]) {
		const soon = shotKey(SHOT_KEY, three, 1.3);
		const late = shotKey(SHOT_KEY, three, 8);
		expect(soon(3) - soon(15)).toBeGreaterThan(3);
		expect(Math.abs(late(6) - late(15))).toBeLessThan(1);
	}
});

// How fast each goes as he catches it, and how hard he pushes in the half
// second after, in plays of the fixture's.
const catches = (lead: number) => {
	const pace: number[] = [];
	const push: number[] = [];
	const was = N.settings.lead;
	N.settings.lead = lead;
	const cases = fx as unknown as {
		start: LearnedStart;
		result: LearnedResult;
	}[];
	for (const [q, c] of [...cases, ...cases, ...cases].entries()) {
		const { frames } = playLearned(N, c.start, c.result, 31 * q + 7);
		const at = (f: number, m: number): [number, number] => [
			(frames[f + 1]!.xy[2 * m]! - frames[f - 1]!.xy[2 * m]!) * 5,
			(frames[f + 1]!.xy[2 * m + 1]! - frames[f - 1]!.xy[2 * m + 1]!) * 5,
		];
		let last = c.start.holder;
		for (let f = 6; f < frames.length - 6; f++) {
			const m = frames[f]!.holder;
			if (m >= 0 && m !== last) {
				last = m;
				const a = at(f, m);
				const b = at(f + 4, m);
				pace.push(Math.hypot(...a));
				push.push(Math.hypot(b[0] - a[0], b[1] - a[1]) / 0.4);
			}
		}
	}
	N.settings.lead = was;
	const mean = (x: number[]) => x.reduce((a, b) => a + b, 0) / x.length;
	return { n: pace.length, pace: mean(pace), push: mean(push) };
};

test("he eases into the catch, and off it", () => {
	const now = catches(1);
	const without = catches(0);
	expect(now.n).toBeGreaterThan(30);
	// (NBA 5.3 ft/s.)
	expect(now.pace).toBeLessThan(6.6);
	expect(now.pace).toBeLessThan(without.pace - 0.6);
	expect(now.push).toBeLessThan(without.push);
});
