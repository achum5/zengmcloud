import { assert, describe, test } from "vitest";
import { joined, soundEraOf } from "./bank.ts";

// (Enough of an AudioBuffer and its context for a loop's join.)
class FakeBuffer {
	readonly data: Float32Array[];
	readonly numberOfChannels: number;
	readonly length: number;
	readonly sampleRate: number;
	constructor(numberOfChannels: number, length: number, sampleRate: number) {
		this.numberOfChannels = numberOfChannels;
		this.length = length;
		this.sampleRate = sampleRate;
		this.data = Array.from(
			{ length: numberOfChannels },
			() => new Float32Array(length),
		);
	}
	getChannelData(c: number) {
		return this.data[c]!;
	}
	copyToChannel(x: Float32Array, c: number) {
		this.data[c]!.set(x);
	}
}
const ctx = {
	createBuffer: (ch: number, len: number, sr: number) =>
		new FakeBuffer(ch, len, sr),
} as unknown as BaseAudioContext;

describe("game sound: the recordings", () => {
	test("a loop comes round with no seam", () => {
		const sr = 1000;
		// (A tone that doesn't fit the loop's length a whole number of times:
		// cut plainly it would jump where it comes round.)
		const f = 7.3;
		const secs = 2;
		const len = (secs + 0.5) * sr + 37;
		const buf = new FakeBuffer(1, len, sr);
		const x = buf.getChannelData(0);
		for (let i = 0; i < len; i++) {
			x[i] = Math.sin((2 * Math.PI * f * i) / sr);
		}
		const out = joined(ctx, buf as unknown as AudioBuffer, secs);
		assert.strictEqual(out.length, secs * sr);
		const y = out.getChannelData(0);
		// End into start: a step no bigger than the tone's own from one sample
		// to the next; through the join, no more than twice that (cut plainly
		// it would jump nearly from one peak to the other).
		const most = (2 * Math.PI * f) / sr + 1e-6;
		assert.isAtMost(Math.abs(y[0]! - y.at(-1)!), most);
		for (let i = 1; i < y.length; i++) {
			assert.isAtMost(Math.abs(y[i]! - y[i - 1]!), most * 2);
		}
	});

	test("too short to join: left as it is", () => {
		const buf = new FakeBuffer(1, 1200, 1000);
		const out = joined(ctx, buf as unknown as AudioBuffer, 1);
		assert.strictEqual(out as unknown, buf);
	});

	test("the organ in the old barns", () => {
		assert.strictEqual(soundEraOf(1962), "organ");
		assert.strictEqual(soundEraOf(1989), "organ");
		assert.strictEqual(soundEraOf(1990), "system");
		assert.strictEqual(soundEraOf(undefined), "system");
	});
});
