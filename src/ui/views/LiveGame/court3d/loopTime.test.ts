import { assert, test } from "vitest";
import { breathOf, isEasyLoop, loopPhase } from "./loopTime.ts";
import { ANIMS } from "./poses.ts";

test("a rhythm goes round at its own beat", () => {
	const a = ANIMS.clap;
	assert.isFalse(isEasyLoop("clap"));
	assert.closeTo(
		loopPhase("clap", 5000, 0.3) - loopPhase("clap", 4000, 0.3),
		a.kind === "loop" ? a.fps / a.n : 0,
		1e-9,
	);
});

test("a way of standing: moved into, held a while, never a jump", () => {
	const held: number[] = [];
	let still = 0;
	let last = loopPhase("easy", 0, 0.7);
	for (let t = 20; t < 120_000; t += 20) {
		const p = loopPhase("easy", t, 0.7);
		// (Round to its first frame again: the same place.)
		const by = Math.abs(p - last - Math.round(p - last));
		assert.isBelow(by, 0.02);
		if (by < 1e-9) {
			still += 20;
		} else if (still > 0) {
			held.push(still);
			still = 0;
		}
		last = p;
	}
	assert.isAbove(held.length, 20);
	assert.isAbove(Math.max(...held) - Math.min(...held), 800);
});

test("his breath: a dozen or so to the minute, between out and in", () => {
	let up = 0;
	let last = breathOf(4, 0);
	let rising = false;
	for (let t = 20; t < 60_000; t += 20) {
		const b = breathOf(4, t);
		assert.isAtMost(Math.abs(b), 1);
		if (b > last && !rising) {
			up++;
		}
		rising = b > last;
		last = b;
	}
	assert.isAtLeast(up, 10);
	assert.isAtMost(up, 18);
});
