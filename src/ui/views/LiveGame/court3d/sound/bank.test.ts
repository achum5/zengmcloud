import { assert, describe, test } from "vitest";
import {
	buildingOf,
	fitted,
	joined,
	loudOf,
	soundEraOf,
	swellOf,
} from "./bank.ts";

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

	test("the silence after a sound isn't held", () => {
		const sr = 1000;
		const buf = new FakeBuffer(1, sr, sr);
		buf.getChannelData(0).fill(0.5, 0, 400);
		const take = buf as unknown as AudioBuffer;
		const cut = fitted(ctx, take, 10, true);
		assert.isAtLeast(cut.length, 400);
		assert.isAtMost(cut.length, 440);
		assert.strictEqual(cut.getChannelData(0)[399], buf.data[0]![399]);
		// (A loop's is its own.)
		assert.strictEqual(fitted(ctx, take, 10, false), take);
	});

	test("nor the silence before it, that some devices' decoders leave on", () => {
		const sr = 1000;
		const at = (from: number) => {
			const buf = new FakeBuffer(1, sr, sr);
			// (What an mp3 has ahead of a sound: next to nothing.)
			buf.getChannelData(0).fill(0.001, 0, from);
			buf.getChannelData(0).fill(0.5, from, from + 300);
			return fitted(ctx, buf as unknown as AudioBuffer, 10, true);
		};
		// (The same sound, whichever device decoded it.)
		assert.strictEqual(at(46).getChannelData(0)[0], 0.5);
		assert.deepEqual(
			at(46).getChannelData(0).slice(0, 300),
			at(0).getChannelData(0).slice(0, 300),
		);
	});

	test("a crowd's recording: where it gets there, and how loud", () => {
		const sr = 1000;
		// (Quiet for 0.8 s, building, full from 1.2 s.)
		const buf = new FakeBuffer(1, 4 * sr, sr);
		const x = buf.getChannelData(0);
		for (let i = 0; i < x.length; i++) {
			const t = i / sr;
			const a = t < 0.8 ? 0.02 : t < 1.2 ? 0.02 + (t - 0.8) * 2.45 : 1;
			x[i] = a * (i % 2 ? 1 : -1);
		}
		const { at, loud } = swellOf(buf as unknown as AudioBuffer);
		assert.isAbove(at, 0.8);
		assert.isBelow(at, 1.2);
		assert.approximately(loud, 0, 0.1);
		const quiet = new FakeBuffer(1, sr, sr);
		quiet.getChannelData(0).fill(0.1);
		assert.approximately(loudOf(quiet as unknown as AudioBuffer), -20, 0.01);
	});

	test("the organ in the old barns", () => {
		assert.strictEqual(soundEraOf(1962), "organ");
		assert.strictEqual(soundEraOf(1989), "organ");
		assert.strictEqual(soundEraOf(1990), "system");
		assert.strictEqual(soundEraOf(undefined), "system");
	});

	test("the building it rings like: by how many it holds, and when", () => {
		assert.strictEqual(buildingOf(19_000, "system"), "arena");
		assert.strictEqual(buildingOf(undefined, "system"), "arena");
		assert.strictEqual(buildingOf(12_000, "system"), "hall");
		assert.strictEqual(buildingOf(18_000, "organ"), "hall");
		assert.strictEqual(buildingOf(6_000, "system"), "gym");
	});
});
