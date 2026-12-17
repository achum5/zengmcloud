import { afterEach, assert, beforeEach, describe, test } from "vitest";
import {
	CALM_MS,
	clipLean,
	detailAt,
	detailFrame,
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
