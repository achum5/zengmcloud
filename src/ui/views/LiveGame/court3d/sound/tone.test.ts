import { assert, describe, test } from "vitest";
import { compile } from "../testGame.ts";
import { crowdOf, HOME } from "./crowd.ts";
import { bandsOf, crowdToneOf, HIGH_WANT, leanOf, LOW_WANT } from "./tone.ts";

const RATE = 24000;
// Noise, as bright or as dull as `k` (each sample this much the last -
// twice over).
const noise = (k: number, secs = 3) => {
	const x = new Float32Array(RATE * secs);
	let s = 12345;
	let y = 0;
	let z = 0;
	for (let i = 0; i < x.length; i++) {
		s ^= s << 13;
		s ^= s >>> 17;
		s ^= s << 5;
		y = k * y + (1 - k) * ((s >>> 0) / 4294967296 - 0.5);
		z = k * z + (1 - k) * y;
		x[i] = z;
	}
	return x;
};
const buf = (x: Float32Array) =>
	({ getChannelData: () => x, sampleRate: RATE }) as unknown as AudioBuffer;
const db = (a: number, b: number) => 10 * Math.log10(a / b);

describe("game sound: the crowd through the building's microphones", () => {
	test("its bands read off the recording", () => {
		const t = new Float32Array(RATE * 2);
		for (let i = 0; i < t.length; i++) {
			t[i] = Math.sin((2 * Math.PI * 150 * i) / RATE);
		}
		const low = bandsOf(t, RATE);
		assert.isAbove(db(low.low, low.mid), 30);
		const white = bandsOf(noise(0), RATE);
		// (White noise: as much a hertz, so the top's band, wider, more.)
		assert.isAbove(white.high, white.mid);
	});

	test("a dull, boomy crowd lifted up top; a bright, thin one cut", () => {
		const dull = crowdToneOf([buf(noise(0.9))]);
		assert.isAbove(dull.high, 3);
		assert.isBelow(dull.low, 0);
		// (White noise, each sample less the last: hardly any low end.)
		const white = noise(0);
		const bright = crowdToneOf([
			buf(white.map((x, i) => x - (white[i - 1] ?? 0))),
		]);
		assert.isBelow(bright.high, 0);
		assert.isAbove(bright.low, 0);
		// (As loud all told, give or take.)
		for (const t of [dull, bright]) {
			assert.isAbove(t.gain, 0.5);
			assert.isBelow(t.gain, 4);
		}
		// (Never lifted further than a phone's speaker takes.)
		assert.isAtMost(bright.low, 8);
		assert.isAtMost(bright.deep, 13);
		// (A thin one given the building's rumble; one with it, no more.)
		assert.isAbove(bright.deep, 3);
		assert.isBelow(dull.deep, bright.deep);
		assert.isAtMost(dull.high, 9);
		assert.isAtMost(dull.top, 10);
		assert.isBelow(LOW_WANT, 0);
		assert.isBelow(HIGH_WANT, 0);
		// (None in: nothing done.)
		assert.deepEqual(crowdToneOf([undefined]), {
			deep: 0,
			low: 0,
			high: 0,
			top: 0,
			gain: 1,
		});
	});
});

describe("game sound: the crowd takes the game as its fans do", () => {
	const { tl } = compile("sound", 140);
	const { reactions } = crowdOf(tl);
	const near = (t: number, ms = 60) =>
		reactions.filter((r) => Math.abs(r.t - t) <= ms);

	test("a steal: theirs a roar, the road team's a groan", () => {
		const steals = tl.beats.filter((b) => b.type === "stl");
		for (const b of steals) {
			const r = near(b.actionStart);
			assert.isTrue(
				r.some((x) => x.home && (x.kind === "roar" || x.kind === "groan")),
			);
		}
	});

	test("a call against them booed; one for them cheered", () => {
		for (const f of tl.fx) {
			if (f.kind !== "whistle" || f.team === undefined) {
				continue;
			}
			const r = near(f.t + 300, 120);
			if (f.team !== HOME && f.call === "foul") {
				assert.isTrue(r.some((x) => x.kind === "boo"));
			}
			if (f.team === HOME && f.call === "clock") {
				assert.isTrue(r.some((x) => x.kind === "cheer"));
			}
		}
	});

	test("every reaction in order and no bigger than all of them", () => {
		for (let k = 1; k < reactions.length; k++) {
			assert.isAtLeast(reactions[k]!.t, reactions[k - 1]!.t);
		}
		assert.isTrue(reactions.every((r) => r.size > 0 && r.size <= 1));
	});
});

test("the louder the crowd, the less of it down low: none sat talking, all of it at the top", () => {
	assert.strictEqual(leanOf(0), 0);
	assert.strictEqual(leanOf(0.3), 0);
	assert.strictEqual(leanOf(1), 1);
	for (let v = 0; v < 1; v += 0.01) {
		assert.isAtLeast(leanOf(v + 0.01), leanOf(v));
	}
});
