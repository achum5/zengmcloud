import { assert, describe, test } from "vitest";
import type { Reel } from "./bank.ts";
import { CrowdReels, earsOf, ReelLayer, WholeLayer } from "./reels.ts";

// (Enough of a device's sound to see what is put on its clock.)
type Played = {
	buf: AudioBuffer;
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
	const on = new Set<{ stop: number; over: () => void }>();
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
					p.buf = src.buffer as AudioBuffer;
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
					on.add({
						stop: at,
						over: () => (src.onended as (() => void) | null)?.(),
					});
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
	// (The sound clock got to here: what is over by then says so.)
	const till = (t: number) => {
		ctx.currentTime = t;
		for (const s of on) {
			if (s.stop <= t) {
				on.delete(s);
				s.over();
			}
		}
	};
	return { ctx: ctx as unknown as BaseAudioContext, played, till };
};
const buf = (secs: number, channels = 1) =>
	({
		duration: secs,
		length: secs * 24000,
		sampleRate: 24000,
		numberOfChannels: channels,
	}) as AudioBuffer;
const nodes = (n: number) =>
	Array.from({ length: n }, () => ({})) as unknown as AudioNode[];

// A layer in pieces: each decoded when asked for (`late`: none but the first
// ever comes).
const reelOf = (n: number, first = 0, late = false) => {
	const bufs = Array.from({ length: n }, () => buf(6.7, 2));
	const asked: number[] = [];
	const reel: Reel = {
		n,
		loud: -20,
		first,
		up: [bufs[first]!],
		load: async (k) => {
			asked.push(k);
			return late ? undefined : bufs[k];
		},
	};
	return { reel, bufs, asked };
};
// (A minute and more of the sound clock, everything asked for coming in
// between frames.)
const minutes = async (
	g: CrowdReels,
	secs: number,
	till: (t: number) => void,
	step = 0.1,
) => {
	for (let t = 0; t < secs; t += step) {
		till(t);
		g.run([true], t, t + 1.5);
		await Promise.resolve();
		await Promise.resolve();
	}
};

const fits = (list: Played[]) => {
	for (let k = 1; k < list.length; k++) {
		const a = list[k - 1]!;
		const b = list[k]!;
		// The next comes in as this one goes out, over the same time.
		assert.approximately(b.at, a.fall[0], 1e-9);
		assert.approximately(b.rise[1], a.fall[1], 1e-9);
		assert.approximately(a.stop, a.fall[0] + a.fall[1], 1e-9);
	}
	for (const p of list) {
		assert.isAtLeast(p.from, 0);
		assert.isAtMost(p.from + (p.stop - p.at) * p.rate, p.buf.duration + 1e-9);
	}
};

describe("game sound: the crowd played straight through", () => {
	test("a layer's pieces one at a time, each fading into the next, never the same order again", async () => {
		const { ctx, played, till } = fakeCtx();
		const { reel, bufs, asked } = reelOf(5, 3);
		const g = new CrowdReels(ctx, nodes(1), 7);
		g.setLayers([new ReelLayer(reel)]);
		await minutes(g, 60, till);
		fits(played);
		const order = played.map((p) => bufs.indexOf(p.buf));
		assert.strictEqual(order[0], 3);
		assert.strictEqual(new Set(order).size, 5);
		// (None again till at least a couple of others have been.)
		for (let k = 1; k < order.length; k++) {
			assert.notInclude(order.slice(Math.max(0, k - 2), k), order[k]);
		}
		const pairs = new Set(order.slice(1).map((j, k) => `${order[k]} ${j}`));
		assert.isAbove(pairs.size, 5);
		// (Nearly all of each, and in the middle: it has both sides of the
		// building in it - and no two times quite the same.)
		assert.isTrue(played.every((p) => p.from <= 1.2 && p.pan === 0));
		assert.strictEqual(new Set(played.map((p) => p.rate)).size, played.length);
		// (Each asked for once a time round, only once the one before the last is
		// over.)
		assert.deepEqual(asked.slice(0, 5), order.slice(1, 6));
		assert.isAtMost(asked.length, played.length);
	});

	test("the next piece late: the crowd goes on, never silent", async () => {
		const { ctx, played, till } = fakeCtx();
		const { reel, bufs } = reelOf(5, 1, true);
		const g = new CrowdReels(ctx, nodes(1), 7);
		g.setLayers([new ReelLayer(reel)]);
		await minutes(g, 40, till);
		assert.isAbove(played.length, 6);
		fits(played);
		assert.isTrue(played.every((p) => p.buf === bufs[1]));
		assert.isAbove(new Set(played.map((p) => p.from)).size, 4);
	});

	test("never more than two pieces held: the one playing and the next", async () => {
		const { ctx, played, till } = fakeCtx();
		const { reel, asked } = reelOf(5);
		const g = new CrowdReels(ctx, nodes(1), 7);
		g.setLayers([new ReelLayer(reel)]);
		let most = 0;
		for (let t = 0; t < 60; t += 0.1) {
			till(t);
			g.run([true], t, t + 1.5);
			await Promise.resolve();
			await Promise.resolve();
			// (All that have come, less those over.)
			most = Math.max(
				most,
				1 + asked.length - played.filter((p) => p.stop <= t).length,
			);
		}
		assert.isAbove(played.length, 8);
		assert.strictEqual(most, 2);
	});

	test("a layer an ear at a time: never the same recording in both", async () => {
		const { ctx, played, till } = fakeCtx();
		const { reel, bufs } = reelOf(8, 3);
		reel.up.push(bufs[4]!);
		const g = new CrowdReels(ctx, nodes(1), 7);
		g.setLayers([earsOf(reel)]);
		await minutes(g, 120, till);
		const ears = [-1, 1].map((pan) => played.filter((p) => p.pan === pan));
		assert.strictEqual(ears[0]!.length + ears[1]!.length, played.length);
		assert.deepEqual(
			ears.map((list) => bufs.indexOf(list[0]!.buf)),
			[3, 4],
		);
		for (const [e, list] of ears.entries()) {
			fits(list);
			const files = new Set(list.map((p) => bufs.indexOf(p.buf)));
			assert.strictEqual(files.size, 4);
			assert.isTrue([...files].every((k) => k % 2 === (e + 1) % 2));
		}
	});

	test("a pack's own loop: long stretches of it, both sides", () => {
		const { ctx, played } = fakeCtx();
		const g = new CrowdReels(ctx, nodes(1), 7);
		g.setLayers([new WholeLayer([buf(20)])]);
		for (let t = 0; t < 120; t += 1 / 60) {
			g.run([true], t, t + 0.35);
		}
		for (const side of [-1, 1]) {
			const list = played.filter((p) => Math.sign(p.pan) === side);
			assert.isAbove(list.length, 10);
			fits(list);
			assert.strictEqual(new Set(list.map((p) => p.from)).size, list.length);
			assert.isTrue(list.every((p) => p.stop - p.at >= 5));
		}
	});

	test("a layer not heard isn't played; wanted again, at once", () => {
		const { ctx, played } = fakeCtx();
		const g = new CrowdReels(ctx, nodes(2), 3);
		g.setLayers([new WholeLayer([buf(10)]), new ReelLayer(reelOf(3).reel)]);
		g.run([false, false], 0, 0.35);
		assert.strictEqual(played.length, 0);
		g.run([false, true], 5, 5.35);
		assert.strictEqual(played.length, 1);
		assert.strictEqual(played[0]!.at, 5);
		// (Quickly in: the crowd's own level eases in about as fast.)
		assert.isBelow(played[0]!.rise[1], 0.1);
	});

	test("a film: every piece here before it starts", async () => {
		const { ctx, played } = fakeCtx();
		const { reel, bufs } = reelOf(4);
		const g = new CrowdReels(ctx, nodes(1), 11);
		g.setLayers([new ReelLayer(reel)]);
		await g.all();
		g.run([true], 0, 40);
		assert.isAtLeast(played.length, 6);
		assert.isTrue(played.every((p) => bufs.includes(p.buf)));
		fits(played);
	});
});
