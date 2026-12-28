import { assert, beforeAll, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { throwOutOf, throwOutRow } from "./throwFrom.ts";
import { runTo, runWithIt, slowTo, upCourt, upWithIt } from "./upCourt.ts";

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

test("a man out toward half court toward half court goes no farther out on his own", () => {
	// Standing there, his middle draw has him stay or come back in.
	for (const x of [38, 41, 44, 48]) {
		assert.isAtMost(upCourt(x, 0, 0.5), 0);
	}
	// The farther out, the sooner he turns back.
	assert.isBelow(upCourt(48, 0, 0.5), upCourt(35, 0, 0.5));
});

test("goes on by how he is going, and by his draw", () => {
	assert.isAbove(upCourt(35, 8, 0.5), upCourt(35, 2, 0.5));
	assert.isAbove(upCourt(35, 2, 0.9), upCourt(35, 2, 0.1));
	// No faster than he is already going, near enough.
	assert.isBelow(upCourt(44, 8, 0.5), 8 * 0.4);
});

test("a run out ends, and he slows to it", () => {
	assert.isAbove(runTo(31, 8, 0.5), runTo(31, 2, 0.5));
	assert.isAbove(runTo(31, 8, 0.9), runTo(31, 8, 0.1));
	// Far to go, he hardly slows; near it, he does; past it, as hard as he can.
	assert.isAbove(slowTo(8, 30), 3);
	assert.isBelow(slowTo(8, 3), 2.4);
	assert.isAbove(slowTo(8, -1), 1.9);
	// Nearly there and slow, he stops there and goes no farther.
	assert.closeTo(slowTo(1, 0.2), 0.2, 1e-9);
	// Step by step he comes to a stop by where it ends.
	let x = 0;
	let v = 10;
	for (let k = 0; k < 20 && v > 0.1; k++) {
		const on = slowTo(v, 9 - x);
		v = Math.max(0, (2 * on) / 0.4 - v);
		x += on;
	}
	assert.closeTo(x, 9, 0.5);
});

test("with the ball too: by where he is, how he is going and his draw", () => {
	for (const x of [10, 17, 22, 27, 32, 37, 42]) {
		// Standing with it, his middle draw has him stay.
		assert.closeTo(upWithIt(x, 0, 0.5), 0, 0.15);
		assert.isAbove(upWithIt(x, 8, 0.5), upWithIt(x, 2, 0.5));
		assert.isAbove(upWithIt(x, 0, 0.9), upWithIt(x, 0, 0.1));
	}
	assert.isAbove(runWithIt(27, 8, 0.5), runWithIt(27, 2, 0.5));
	// Farther out, a run back out with it is shorter.
	assert.isBelow(runWithIt(42, 8, 0.5), runWithIt(22, 8, 0.5));
});

test("thrown from far out of where he got it less than from as far in", () => {
	for (const x of [8, 14, 20, 26]) {
		const row = throwOutRow(x);
		assert.isBelow(throwOutOf(row, 11), throwOutOf(row, 0) - 0.4);
	}
	// Between two depths, between the two.
	const mid = throwOutOf(throwOutRow(17), 9);
	const ends = [14, 20].map((x) => throwOutOf(throwOutRow(x), 9));
	assert.closeTo(mid, (ends[0]! + ends[1]!) / 2, 1e-9);
	// Past either end of the floor it holds.
	assert.closeTo(
		throwOutOf(throwOutRow(60), 0),
		throwOutOf(throwOutRow(38), 0),
		1e-9,
	);
});

test("a mate out by half court comes into the play", () => {
	const cases = fx as unknown as {
		start: LearnedStart;
		result: LearnedResult;
	}[];
	// Each mate in turn standing 44 ft out as it starts: how much of the time
	// from 3 s on he is out past 40.
	const out = (settings: Partial<Nets["settings"]>) => {
		const nets = { ...N, settings: { ...N.settings, ...settings } };
		let far = 0;
		let n = 0;
		for (const [q, c] of cases.entries()) {
			for (const [i, man] of c.start.men.entries()) {
				if (!man.off || i === c.start.holder || i === c.result.shooter) {
					continue;
				}
				const hist = c.start.hist.map((men) =>
					men.map((at, k): [number, number] => (k === i ? [44, at[1]] : at)),
				);
				const F = playLearned(
					nets,
					{ ...c.start, hist },
					c.result,
					q + 1,
				).frames;
				for (let f = 30; f < F.length; f++) {
					far += F[f]!.xy[2 * i]! > 40 ? 1 : 0;
					n += 1;
				}
			}
		}
		return far / n;
	};
	// (0.10; at 48, as it was, 0.12; not held to it at all, 0.27.)
	assert.isBelow(out({}), 0.45 * out({ upW: 0 }));
}, 300_000);
