import { afterEach, assert, beforeEach, describe, test } from "vitest";
import {
	CALM_MS,
	clipLean,
	detailAt,
	detailCardReading,
	detailCardSlow,
	detailFrame,
	detailPageGone,
	detailFromBottom,
	detailNow,
	detailTest,
	leanNow,
	PHONE_STEPS,
} from "./detail.ts";
import {
	buildWaits,
	buildsWaitingClear,
	workerDown,
	workerUp,
} from "./held.ts";
import { memoryTest } from "./memory.ts";
import { pictureMost, picturesAgain, sendPicture } from "./gpu/cardSize.ts";
import { CARD_SCALES, makeCardRes, sizeCard } from "./resolution.ts";

// THE STEP OF DETAIL (see detail.ts): a phone begins at the bottom, steps up
// only with room for it and at a quiet moment, and back down at once when
// the browser is short of memory.
describe("3D: step of detail", () => {
	beforeEach(() => {
		buildsWaitingClear();
	});
	afterEach(() => {
		memoryTest.reset();
		detailTest.reset();
	});

	test("a phone begins coarse; a step up only quiet, calm, nothing staged", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		assert.strictEqual(detailAt().at, 1);
		assert.deepEqual(detailNow(), PHONE_STEPS[1]);
		// (Too soon.)
		assert.isFalse(detailFrame(t0 + 1000, true));
		// (Calm long enough, but the ball live.)
		assert.isFalse(detailFrame(t0 + CALM_MS + 1000, false));
		// (A game's builder up - and down only a moment ago.)
		// - the lean step at once, its pictures sent again.)
		const builder = {};
		workerUp(builder, "builder");
		assert.isTrue(detailFrame(t0 + CALM_MS + 1000, true));
		assert.strictEqual(detailAt().at, 0);
		assert.isFalse(detailNow().deepHeads);
		workerDown(builder);
		assert.isFalse(detailFrame(t0 + CALM_MS + 2000, true));
		// (Whatever another test's staging left waiting meanwhile, not this.)
		buildsWaitingClear();
		// Quiet, calm, nothing built a while: out of the lean step.
		assert.isTrue(detailFrame(t0 + 2 * CALM_MS + 1000, true));
		assert.strictEqual(detailAt().at, 1);
		assert.isTrue(detailNow().deepHeads);
		// Quiet, calm, nothing staged a while: up a step - its pictures sent
		// again.
		assert.isTrue(detailFrame(t0 + 3 * CALM_MS + 2000, true));
		assert.strictEqual(detailAt().at, 2);
		// (And not again till it has been calm a while at it.)
		assert.isFalse(detailFrame(t0 + 3 * CALM_MS + 3000, true));
		assert.isTrue(detailFrame(t0 + 4 * CALM_MS + 3000, true));
		assert.strictEqual(detailAt().at, 3);
		// The top: a phone as it was.
		assert.strictEqual(detailNow().frame, 0.8e6);
		assert.isFalse(detailFrame(t0 + 6 * CALM_MS, true));
	});

	test("a game waiting to be built: the lean step, out once it is built", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		const done = buildWaits();
		assert.isTrue(detailFrame(t0 + 1000, false));
		assert.isFalse(detailNow().deepHeads);
		assert.strictEqual(detailNow().lettering, 0);
		done();
		assert.isFalse(detailFrame(t0 + CALM_MS, true));
		assert.isTrue(detailFrame(t0 + CALM_MS + 2000, true));
		assert.isTrue(detailNow().deepHeads);
	});

	test("short of memory: a step down at once, none up for a while", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		detailFrame(t0 + CALM_MS + 1000, true);
		detailFrame(t0 + 2 * CALM_MS + 2000, true);
		assert.strictEqual(detailAt().at, 3);
		for (let at = 0; at < 1000; at += 150) {
			memoryTest.full(at);
		}
		// (Straight to the lean step.)
		assert.strictEqual(detailAt().at, 0);
		// (Its pictures sent again smaller at the next frame, quiet or not.)
		assert.isTrue(detailFrame(performance.now(), false));
		assert.isFalse(detailFrame(performance.now() + 1000, true));
	});

	test("a computer: at its top, always - a game built beside it or not", () => {
		detailTest.phone(false);
		assert.deepEqual(detailAt(), { at: 1, of: 2 });
		const builder = {};
		workerUp(builder, "builder");
		assert.isFalse(detailFrame(performance.now() + 10 * CALM_MS, true));
		workerDown(builder);
		assert.strictEqual(detailNow().frame, 2.6e6);
		assert.isTrue(detailNow().crowd);
		assert.isFalse(leanNow());
		// (Short of memory: still its top - its lean step a clip's alone.)
		for (let at = 0; at < 1000; at += 150) {
			memoryTest.full(at);
		}
		assert.strictEqual(detailAt().at, 1);
	});

	test("a clip: the lean step from its first frame to its last, on any device", () => {
		for (const phone of [true, false]) {
			detailTest.phone(phone);
			const t0 = performance.now();
			const done = clipLean();
			assert.strictEqual(detailAt().at, 0);
			assert.isTrue(leanNow());
			assert.isFalse(detailNow().deepHeads);
			assert.isFalse(detailNow().crowd);
			assert.strictEqual(detailNow().lettering, 0);
			// (Its frames begun: still there - and never a step up while it
			// is on, however quiet and calm.)
			detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			detailFrame(t0, true);
			assert.isFalse(detailFrame(t0 + 10 * CALM_MS, true));
			assert.strictEqual(detailAt().at, 0);
			// Gone: the next game begins where a game begins.
			done();
			done();
			detailFromBottom();
			assert.strictEqual(detailAt().at, 1);
			assert.isFalse(leanNow());
			detailTest.reset();
		}
	});

	test("pictures round the game sent coarser, and again finer a step up", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		const calls: string[] = [];
		const gl = {
			TEXTURE0: 0x84c0,
			TEXTURE_2D: 0x0de1,
			ACTIVE_TEXTURE: 0x84e0,
			TEXTURE_BINDING_2D: 0x8069,
			isContextLost: () => false,
			isTexture: () => true,
			getParameter: (p: number) => (p === 0x84e0 ? 0x84c3 : "other"),
			activeTexture: (u: number) => calls.push(`unit ${u - 0x84c0}`),
			bindTexture: (_t: number, x: unknown) => calls.push(`bind ${x}`),
			generateMipmap: () => calls.push("mips"),
		} as unknown as WebGL2RenderingContext;
		const named = (name: string) =>
			({ toString: () => name }) as unknown as WebGLTexture;
		const tex = named("tex");
		const pic = { width: 2000, height: 1000 } as unknown as HTMLCanvasElement;
		const court = named("court");
		const sent: number[] = [];
		sendPicture(gl, tex, pic, () => sent.push(pictureMost()), {
			mips: true,
		});
		sendPicture(gl, court, pic, () => calls.push("court"), { plain: true });
		assert.deepEqual(sent, [640]);
		calls.length = 0;
		assert.isTrue(detailFrame(t0 + CALM_MS + 1000, true));
		assert.strictEqual(picturesAgain(), 1);
		assert.deepEqual(sent, [640, 896]);
		// (Onto its own texture, its smaller copies made again, and the card
		// left bound as it was - the court, at the top step from the first,
		// not sent again.)
		assert.deepEqual(calls, [
			"unit 0",
			"bind tex",
			"mips",
			"bind other",
			"unit 3",
		]);
	});

	test("the card slow on what it draws: a step down on trial, kept, not climbed to again here", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			detailFrame(t0 + CALM_MS + 1000, true);
			detailFrame(t0 + 2 * CALM_MS + 2000, true);
			assert.strictEqual(detailAt().at, 3);
			// (Alex's iPhone 16 Pro Max at the top step, 2026-12-19: the card
			// 18.5 ms a frame at 0.61 million pixels, fewer no faster.)
			const t1 = t0 + 3 * CALM_MS;
			detailCardSlow(t1, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			// (Its pictures sent again at the next frame, quiet or not.)
			assert.isTrue(detailFrame(t1 + 100, false));
			// (Not judged on the card's times as its pictures go up again, nor
			// on another size's, nor stepped up while it is on trial.)
			detailCardReading(t1 + 1000, 30, 0.61e6);
			detailCardReading(t1 + 4000, 15.5, 0.42e6);
			assert.isFalse(detailFrame(t1 + CALM_MS + 1000, true));
			detailCardReading(t1 + 5000, 15.4, 0.61e6);
			detailCardReading(t1 + 10_000, 15.6, 0.61e6);
			// (Another step down for the card meanwhile: one at a time.)
			detailCardSlow(t1 + 11_000, 16, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			detailCardReading(t1 + 15_000, 15.5, 0.61e6);
			// Faster for it: kept - no higher, now or the next game here.
			assert.strictEqual(JSON.parse(kept.get(detailTest.cardKey)!).top, 2);
			assert.isFalse(detailFrame(t1 + 10 * CALM_MS, true));
			assert.strictEqual(detailAt().at, 2);
			detailTest.reset();
			detailTest.phone(true);
			const t2 = performance.now();
			detailFrame(t2 + CALM_MS + 1000, true);
			detailFrame(t2 + 2 * CALM_MS + 2000, true);
			detailFrame(t2 + 3 * CALM_MS + 3000, true);
			assert.strictEqual(detailAt().at, 2);
			// Still slow on what it draws there: a step further down, on trial.
			detailCardSlow(t2 + 4 * CALM_MS, 16.9, 0.42e6);
			assert.strictEqual(detailAt().at, 1);
			// Never below where a game begins (the lean step is for memory).
			detailCardSlow(t2 + 5 * CALM_MS, 16.9, 0.42e6);
			assert.strictEqual(detailAt().at, 1);
		});
	});

	test("the card no faster a step down: not its detail - back up when quiet, not again this game", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			detailFrame(t0 + CALM_MS + 1000, true);
			detailFrame(t0 + 2 * CALM_MS + 2000, true);
			assert.strictEqual(detailAt().at, 3);
			const t1 = t0 + 3 * CALM_MS;
			detailCardSlow(t1, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			assert.isTrue(detailFrame(t1 + 100, false));
			for (const at of [5000, 10_000, 15_000]) {
				detailCardReading(t1 + at, 18.2, 0.61e6);
			}
			assert.isUndefined(kept.get(detailTest.cardKey));
			// (Back up as any step is taken: quiet, calm.)
			assert.isFalse(detailFrame(t1 + CALM_MS + 1000, false));
			assert.isTrue(detailFrame(t1 + CALM_MS + 1000, true));
			assert.strictEqual(detailAt().at, 3);
			// None again this game...
			detailCardSlow(t1 + 2 * CALM_MS, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 3);
			// ...but the next game, judged again.
			detailFromBottom();
			const t2 = performance.now();
			detailFrame(t2 + CALM_MS + 1000, true);
			detailFrame(t2 + 2 * CALM_MS + 2000, true);
			assert.strictEqual(detailAt().at, 3);
			detailCardSlow(t2 + 3 * CALM_MS, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
		});
	});

	test("a step for anything else while one for the card is on trial: nothing judged, nothing kept", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			detailFrame(t0 + CALM_MS + 1000, true);
			detailFrame(t0 + 2 * CALM_MS + 2000, true);
			detailCardSlow(t0 + 3 * CALM_MS, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			assert.strictEqual(detailAt().at, 0);
			for (const at of [5000, 10_000, 15_000]) {
				detailCardReading(t0 + 3 * CALM_MS + at, 9, 0.61e6);
			}
			assert.isUndefined(kept.get(detailTest.cardKey));
		});
	});

	test("a computer: the card's slow frames are no step of its", () => {
		storing((kept) => {
			detailTest.phone(false);
			detailCardSlow(performance.now(), 25, 2.6e6);
			assert.deepEqual(detailAt(), { at: 1, of: 2 });
			assert.isUndefined(kept.get(detailTest.cardKey));
		});
	});

	test("what was found kept with its ladder's steps, a few days", () => {
		storing((kept) => {
			const day = 24 * 3600 * 1000;
			for (const [was, top] of [
				[{ top: 2, of: PHONE_STEPS.length, at: Date.now() - day }, 2],
				[{ top: 2, of: PHONE_STEPS.length, at: Date.now() - 4 * day }, 3],
				[{ top: 2, of: PHONE_STEPS.length + 1, at: Date.now() }, 3],
				// (Never under where a game begins.)
				[{ top: 0, of: PHONE_STEPS.length, at: Date.now() }, 1],
			] as const) {
				kept.set(detailTest.cardKey, JSON.stringify(was));
				detailTest.reset();
				detailTest.phone(true);
				const t0 = performance.now();
				for (let i = 1; i <= 4; i++) {
					detailFrame(t0 + i * (CALM_MS + 1000), true);
				}
				assert.strictEqual(detailAt().at, top);
			}
		});
	});

	test("short of memory at a step, nothing built beside it: the step too much here, the next game lean", () => {
		storing((kept) => {
			detailTest.phone(true);
			const done = detailFromBottom();
			const t0 = performance.now();
			assert.strictEqual(detailAt().at, 1);
			// (Ben's iPhone 15, 2026-12-20: short of memory a second after
			// each climb to the step a game begins on.)
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			assert.strictEqual(detailAt().at, 0);
			assert.strictEqual(JSON.parse(kept.get(detailTest.memKey)!).top, 0);
			memoryTest.reset();
			// Calm, quiet, nothing built a long while: no higher.
			for (let i = 1; i <= 4; i++) {
				detailFrame(t0 + i * (CALM_MS + 1000), true);
			}
			assert.strictEqual(detailAt().at, 0);
			done();
			// The next game here: begun lean, its heads drawn plainly from
			// before its first frame - and anything else after it as ever.
			detailTest.reset();
			detailTest.phone(true);
			const done2 = detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			assert.isTrue(leanNow());
			done2();
			assert.isFalse(leanNow());
		});
	});

	test("short of memory with a game built beside the page, or no game up: nothing kept", () => {
		storing((kept) => {
			detailTest.phone(true);
			// (No game up: a picture of a team, say.)
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			memoryTest.reset();
			const done = detailFromBottom();
			const building = buildWaits();
			const t0 = performance.now();
			detailFrame(t0, false);
			assert.strictEqual(detailAt().at, 0);
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			assert.isUndefined(kept.get(detailTest.memKey));
			building();
			done();
		});
	});

	test("the page gone at a step: kept as too much, a week; never under the lean step", () => {
		storing((kept) => {
			detailTest.phone(true);
			detailPageGone(0);
			assert.isUndefined(kept.get(detailTest.memKey));
			detailPageGone(2);
			assert.strictEqual(JSON.parse(kept.get(detailTest.memKey)!).top, 1);
			detailPageGone(1);
			assert.strictEqual(JSON.parse(kept.get(detailTest.memKey)!).top, 0);
			// (A note from before the step was kept: the step a game begins on.)
			kept.delete(detailTest.memKey);
			detailPageGone(undefined);
			assert.strictEqual(JSON.parse(kept.get(detailTest.memKey)!).top, 0);
			const day = 24 * 3600 * 1000;
			for (const [was, at] of [
				[{ top: 0, of: PHONE_STEPS.length, at: Date.now() - 6 * day }, 0],
				[{ top: 0, of: PHONE_STEPS.length, at: Date.now() - 8 * day }, 1],
				[{ top: 0, of: PHONE_STEPS.length + 1, at: Date.now() }, 1],
			] as const) {
				kept.set(detailTest.memKey, JSON.stringify({ ...was, why: "" }));
				detailTest.reset();
				detailTest.phone(true);
				const done = detailFromBottom();
				assert.strictEqual(detailAt().at, at);
				done();
			}
		});
	});

	test("a phone's frame no finer than the step has it, finer a step up", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		const res = makeCardRes(0, false);
		const canvas = { width: 0, height: 0 } as Parameters<typeof sizeCard>[0];
		const laid = { w: 0, h: 0 };
		const size = { w: 1179, h: 663 };
		const px = () => {
			sizeCard(canvas, size, res, laid, true);
			return res.px * CARD_SCALES[res.level]! ** 2;
		};
		assert.isAtMost(px(), 0.6e6);
		// (Not made finer than that by frames on time either.)
		res.top = 0;
		res.level = 0;
		assert.isAtMost(px(), 0.6e6);
		detailFrame(t0 + CALM_MS + 1000, true);
		detailFrame(t0 + 2 * CALM_MS + 2000, true);
		assert.isAbove(px(), 0.6e6);
		assert.isAtMost(px(), 0.8e6);
	});
});

// This device's storage, for the length of `f`.
const storing = (f: (kept: Map<string, string>) => void) => {
	const kept = new Map<string, string>();
	const was = (globalThis as { localStorage?: unknown }).localStorage;
	(globalThis as { localStorage?: unknown }).localStorage = {
		getItem: (k: string) => kept.get(k) ?? null,
		setItem: (k: string, v: string) => kept.set(k, v),
		removeItem: (k: string) => kept.delete(k),
	};
	try {
		f(kept);
	} finally {
		(globalThis as { localStorage?: unknown }).localStorage = was;
	}
};
