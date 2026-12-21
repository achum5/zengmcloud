import { assert, describe, test } from "vitest";
import { CrowdGrains } from "./grains.ts";

// (Enough of a device's sound to see what is put on its clock.)
type Played = {
	at: number;
	from: number;
	rate: number;
	stop: number;
	rise: [number, number];
	fall: [number, number];
	pan: number;
};
const fakeCtx = () => {
	const played: Played[] = [];
	const node = () => ({ connect(_to?: unknown) {}, disconnect() {} });
	const ctx = {
		currentTime: 0,
		createGain() {
			const curves: [number, number][] = [];
			const g = {
				...node(),
				gain: {
					value: 1,
					setValueCurveAtTime(_c: Float32Array, at: number, d: number) {
						curves.push([at, d]);
					},
				},
				curves,
			};
			return g;
		},
		createStereoPanner() {
			return { ...node(), pan: { value: 0 } };
		},
		createBufferSource() {
			const p: Partial<Played> = {};
			let gain: { curves: [number, number][] } | undefined;
			let pan: { pan: { value: number } } | undefined;
			const src = {
				...node(),
				buffer: null as unknown,
				playbackRate: { value: 1 },
				onended: null as unknown,
				connect(g: { curves: [number, number][] }) {
					gain = g;
				},
				start(at: number, from: number) {
					p.at = at;
					p.from = from;
					p.rate = src.playbackRate.value;
				},
				stop(at?: number) {
					if (at === undefined) {
						return;
					}
					p.stop = at;
					p.rise = gain!.curves[0]!;
					p.fall = gain!.curves[1]!;
					p.pan = pan?.pan.value ?? 0;
					played.push(p as Played);
				},
				setPan(x: { pan: { value: number } }) {
					pan = x;
				},
			};
			return src;
		},
	};
	// (A panner hung on the gain it follows.)
	const make = ctx.createGain;
	ctx.createGain = () => {
		const g = make();
		const conn = g.connect;
		g.connect = (to: unknown) => {
			const t = to as { pan?: { value: number } };
			if (t.pan) {
				last?.setPan(t as { pan: { value: number } });
			}
			return conn();
		};
		return g;
	};
	let last: { setPan: (x: { pan: { value: number } }) => void } | undefined;
	const mk = ctx.createBufferSource;
	ctx.createBufferSource = () => {
		const s = mk();
		last = s;
		return s;
	};
	return { ctx: ctx as unknown as BaseAudioContext, played };
};
const buf = (secs: number) =>
	({ duration: secs, length: secs * 24000, sampleRate: 24000 }) as AudioBuffer;

describe("game sound: the crowd never the same twice", () => {
	test("as loud all the while: each stretch fading into the next", () => {
		const { ctx, played } = fakeCtx();
		const g = new CrowdGrains(ctx, [{}, {}] as unknown as AudioNode[], 7);
		g.setBuffers([buf(10.5), buf(10.5)]);
		for (let t = 0; t < 120; t += 1 / 60) {
			g.run([true, false], t, t + 0.35);
		}
		const runs = new Map<number, Played[]>();
		for (const p of played) {
			const side = Math.sign(p.pan);
			runs.set(side, [...(runs.get(side) ?? []), p]);
		}
		// (Both sides of the building.)
		assert.strictEqual(runs.size, 2);
		for (const list of runs.values()) {
			list.sort((a, b) => a.at - b.at);
			for (let k = 1; k < list.length; k++) {
				const a = list[k - 1]!;
				const b = list[k]!;
				// The next comes in as this one goes out, over the same time.
				assert.approximately(b.at, a.fall[0], 1e-9);
				assert.approximately(b.rise[1], a.fall[1], 1e-9);
				assert.approximately(a.stop, a.fall[0] + a.fall[1], 1e-9);
			}
			// Every stretch from somewhere else in the recording, and never
			// past its end.
			const froms = list.map((p) => p.from);
			assert.strictEqual(new Set(froms).size, froms.length);
			for (const p of list) {
				assert.isAtMost(p.from + (p.stop - p.at) * p.rate, 10.5 + 1e-9);
				assert.isAtLeast(p.from, 0);
			}
			// About two seconds and more apart: not a buzz of little bits.
			const gaps = list.slice(1).map((b, k) => b.at - list[k]!.at);
			assert.isAbove(Math.min(...gaps), 0.9);
			assert.isBelow(Math.max(...gaps), 3);
		}
	});

	test("a layer not heard isn't played; wanted again, at once", () => {
		const { ctx, played } = fakeCtx();
		const g = new CrowdGrains(ctx, [{}, {}] as unknown as AudioNode[], 3);
		g.setBuffers([buf(10), buf(10)]);
		g.run([false, false], 0, 0.35);
		assert.strictEqual(played.length, 0);
		g.run([false, true], 5, 5.35);
		assert.strictEqual(played.length, 2);
		for (const p of played) {
			assert.strictEqual(p.at, 5);
			// (Quickly in: the crowd's own level eases in about as fast.)
			assert.isBelow(p.rise[1], 0.1);
		}
	});

	test("the same game, the same crowd", () => {
		const a = fakeCtx();
		const b = fakeCtx();
		for (const { ctx } of [a, b]) {
			const g = new CrowdGrains(ctx, [{}] as unknown as AudioNode[], 11);
			g.setBuffers([buf(10)]);
			g.run([true], 0, 30);
		}
		assert.deepEqual(
			a.played.map((p) => p.from),
			b.played.map((p) => p.from),
		);
	});
});
