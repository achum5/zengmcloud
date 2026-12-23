import { assert, describe, test } from "vitest";
import type { Reel } from "./bank.ts";
import { Records } from "./records.ts";
import { Takes } from "./takes.ts";

// (Enough of a device's sound to see what is put on its clock.)
type Played = {
	buf: unknown;
	at: number;
	stop?: number;
	loop: [number, number];
};
const fakeCtx = () => {
	const played: Played[] = [];
	const ctx = {
		currentTime: 0,
		createBufferSource() {
			const src = {
				buffer: undefined as unknown,
				loop: false,
				playbackRate: { value: 1 },
				loopStart: 0,
				loopEnd: 0,
				connect() {},
				disconnect() {},
				start(at: number) {
					played.push({
						buf: src.buffer,
						at,
						loop: [src.loopStart, src.loopEnd],
					});
				},
				stop(at: number) {
					played.find(
						(p) => p.buf === src.buffer && p.stop === undefined,
					)!.stop = at;
				},
			};
			return src;
		},
	};
	return { ctx: ctx as unknown as BaseAudioContext & typeof ctx, played };
};
const reelOf = (n: number, up = 0, first = 0) => {
	const bufs = Array.from({ length: n }, (_, k) => ({ k }) as unknown);
	const reel = {
		n,
		loud: -20,
		loops: bufs.map((_, k) => 10 + k),
		first,
		up: Array.from({ length: up }, (_, k) => bufs[(first + k) % n]),
		load: async (k: number) => bufs[k],
	} as unknown as Reel;
	return { reel, bufs };
};
const settle = async () => {
	for (let i = 0; i < 4; i++) {
		await Promise.resolve();
	}
};

describe("game sound: the building's records", () => {
	test("another each time it comes on, from its top, round on the beat", async () => {
		const { ctx, played } = fakeCtx();
		const { reel, bufs } = reelOf(3, 0, 1);
		const r = new Records(ctx, {} as AudioNode, reel);
		// (On for five seconds in every ten.)
		for (let t = 0; t < 40; t += 0.1) {
			ctx.currentTime = t;
			r.run(t % 10 < 5, t);
			await settle();
		}
		const order = played.map((p) => bufs.indexOf(p.buf));
		assert.strictEqual(order.length, 4);
		assert.strictEqual(order[0], 1);
		for (let k = 1; k < order.length; k++) {
			assert.notStrictEqual(order[k], order[k - 1]);
		}
		for (const [k, p] of played.entries()) {
			assert.approximately(p.at, 10 * k, 0.25);
			assert.approximately(p.stop!, 10 * k + 5.7, 0.25);
			assert.approximately(
				p.loop[1] - p.loop[0],
				10 + bufs.indexOf(p.buf),
				1e-9,
			);
		}
	});

	test("turned down for a moment: the same one goes on", async () => {
		const { ctx, played } = fakeCtx();
		const r = new Records(ctx, {} as AudioNode, reelOf(3).reel);
		for (let t = 0; t < 10; t += 0.1) {
			ctx.currentTime = t;
			r.run(!(t > 4 && t < 4.5), t);
			await settle();
		}
		assert.strictEqual(played.length, 1);
	});

	test("no longer wanted by the time it is here: not played", async () => {
		const { ctx, played } = fakeCtx();
		const r = new Records(ctx, {} as AudioNode, reelOf(3).reel);
		r.run(true, 0);
		ctx.currentTime = 2;
		await settle();
		assert.strictEqual(played.length, 0);
		// (Nor once the game is gone.)
		r.run(true, 2);
		r.stop();
		await settle();
		assert.strictEqual(played.length, 0);
	});

	test("a sound pack's: held whole, round on all of each", () => {
		const { ctx, played } = fakeCtx();
		const own = [{}, {}] as unknown as AudioBuffer[];
		const r = new Records(ctx, {} as AudioNode, own);
		for (let t = 0; t < 20; t += 0.1) {
			r.run(t % 10 < 5, t);
		}
		assert.deepEqual(
			played.map((p) => p.buf),
			own,
		);
		assert.deepEqual(played[0]!.loop, [0, 0]);
	});
});

describe("game sound: a cheer's takes", () => {
	test("two at once, others the next time", async () => {
		const { reel, bufs } = reelOf(5, 2, 3);
		const takes = new Takes(reel, 2);
		const heard: number[] = [];
		for (let i = 0; i < 5; i++) {
			heard.push(bufs.indexOf(takes.get(0)), bufs.indexOf(takes.get(1)));
			takes.turn();
			await settle();
		}
		assert.deepEqual(heard.slice(0, 2), [3, 4]);
		// (Never one of the two just heard, nor the same one either side.)
		for (let k = 0; k < heard.length; k += 2) {
			assert.notStrictEqual(heard[k], heard[k + 1]);
			for (const was of heard.slice(Math.max(0, k - 2), k)) {
				assert.notInclude(heard.slice(k, k + 2), was);
			}
		}
	});

	test("a voice's: one at a time, the next one ready", async () => {
		const { reel, bufs } = reelOf(4, 2, 1);
		const takes = new Takes(reel, 1);
		assert.strictEqual(takes.sides, 1);
		// (Its own now: the bank lets go of them, so that heard ones can go.)
		assert.strictEqual(reel.up.length, 0);
		const heard: number[] = [];
		for (let i = 0; i < 6; i++) {
			heard.push(bufs.indexOf(takes.get(0)));
			const was = takes.get(0);
			const then = takes.get(1);
			takes.turn();
			// (The one after it is here at once, loaded or not.)
			assert.notStrictEqual(takes.get(0), was);
			assert.strictEqual(takes.get(0), then);
			await settle();
		}
		assert.deepEqual(heard.slice(0, 2), [1, 2]);
		assert.notInclude(heard, -1);
	});

	test("the next ones not here yet: the last again", () => {
		const { reel, bufs } = reelOf(5, 2);
		const takes = new Takes(reel, 2);
		takes.turn();
		assert.strictEqual(bufs.indexOf(takes.get(0)), 0);
	});
});
