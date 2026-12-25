import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	CALM_MS,
	clipLean,
	COMPUTER_STEPS,
	headsAheadHeldNow,
	headsHeldNow,
	detailAt,
	detailCardReading,
	detailCardSlow,
	detailFrame,
	detailFromBottom,
	detailNow,
	detailTest,
	headsComingBy,
	leanNow,
	PHONE_STEPS,
} from "./detail.ts";
import {
	buildWaits,
	buildsWaitingClear,
	workerDown,
	workerUp,
} from "./held.ts";
import { tellHere } from "./here.ts";
import { onCard, paintedAgain, sentToCard } from "./letGo.ts";
import { memoryTest } from "./memory.ts";
import { pictureMost, picturesAgain, sendPicture } from "./gpu/cardSize.ts";
import { makeCardRes, seenPx, sizeCard } from "./resolution.ts";

// THE STEP OF DETAIL (see detail.ts): a phone begins at the bottom, steps up
// only with room for it and at a quiet moment, and back down at once when
// the browser is short of memory.
describe("3D: step of detail", () => {
	beforeEach(() => {
		buildsWaitingClear();
		// (Nor heads another file's tests left being made.)
		headsComingBy(() => 0);
	});
	afterEach(() => {
		memoryTest.reset();
		detailTest.reset();
	});

	test("a phone begins lean; a step up only quiet, calm, nothing staged", () => {
		detailTest.phone(true);
		// (Whole milliseconds: a part of one rounds a hair short of CALM_MS.)
		const t0 = Math.round(performance.now());
		assert.strictEqual(detailAt().at, 0);
		assert.deepEqual(detailNow(), PHONE_STEPS[0]);
		// (Calm long enough at the lean step: the step above it.)
		assert.isTrue(detailFrame(t0 + CALM_MS + 1000, true));
		assert.strictEqual(detailAt().at, 1);
		// (Too soon.)
		assert.isFalse(detailFrame(t0 + CALM_MS + 2000, true));
		// (Calm long enough, but the ball live.)
		assert.isFalse(detailFrame(t0 + 2 * CALM_MS + 1000, false));
		// (A game's builder up - and down only a moment ago.)
		// - the lean step at once, its pictures sent again.)
		const builder = {};
		workerUp(builder, "builder");
		assert.isTrue(detailFrame(t0 + 2 * CALM_MS + 1000, true));
		assert.strictEqual(detailAt().at, 0);
		assert.isTrue(detailNow().lean);
		workerDown(builder);
		// (Whatever another test's staging left waiting meanwhile, not this.)
		buildsWaitingClear();
		assert.isFalse(detailFrame(t0 + 2 * CALM_MS + 2000, true));
		// Quiet, calm, nothing built a while: out of the lean step.
		assert.isTrue(detailFrame(t0 + 3 * CALM_MS + 1000, true));
		assert.strictEqual(detailAt().at, 1);
		assert.isFalse(detailNow().lean);
		// Quiet, calm, nothing staged a while: up a step - its pictures sent
		// again.
		assert.isTrue(detailFrame(t0 + 4 * CALM_MS + 2000, true));
		assert.strictEqual(detailAt().at, 2);
		// (And not again till it has been calm a while at it.)
		assert.isFalse(detailFrame(t0 + 4 * CALM_MS + 3000, true));
		assert.isTrue(detailFrame(t0 + 5 * CALM_MS + 3000, true));
		assert.strictEqual(detailAt().at, 3);
		// The top: a phone as it was.
		assert.strictEqual(detailNow().frame, 0.8e6);
		assert.isFalse(detailFrame(t0 + 7 * CALM_MS, true));
	});

	test("a game waiting to be built: the lean step, out once it is built", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		const done = buildWaits();
		// (Lean from the first: nothing to send again.)
		assert.isFalse(detailFrame(t0 + 1000, false));
		assert.isTrue(detailNow().lean);
		assert.strictEqual(detailNow().lettering, 0);
		done();
		assert.isFalse(detailFrame(t0 + CALM_MS, true));
		assert.isTrue(detailFrame(t0 + CALM_MS + 2000, true));
		assert.isFalse(detailNow().lean);
	});

	test("short of memory: a step down at once, none up for a while", () => {
		detailTest.phone(true);
		const t0 = performance.now();
		climb(t0, 3);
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

	test("a phone's game drawn plainly at every step, a computer's at none", () => {
		assert.isTrue(PHONE_STEPS.every((s) => s.plain));
		assert.isFalse(COMPUTER_STEPS.some((s) => s.plain));
	});

	test("a man close on a phone with his head made small at every step - none made again as it climbs - on a computer whole", () => {
		assert.isTrue(PHONE_STEPS.every((s) => s.close === "small"));
		assert.isTrue(COMPUTER_STEPS.every((s) => s.close === "whole"));
	});

	test("a clip: the lean step from its first frame to its last, on any device", () => {
		for (const phone of [true, false]) {
			detailTest.phone(phone);
			const t0 = performance.now();
			const done = clipLean();
			assert.strictEqual(detailAt().at, 0);
			assert.isTrue(leanNow());
			assert.isTrue(detailNow().lean);
			assert.isFalse(detailNow().crowd);
			assert.strictEqual(detailNow().lettering, 0);
			// (Its heads made for it as any game's; a later game's wait on a
			// phone.)
			assert.isFalse(headsHeldNow());
			assert.isFalse(headsAheadHeldNow());
			// (Its frames begun: still there - and never a step up while it
			// is on, however quiet and calm.)
			detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			detailFrame(t0, true);
			assert.isFalse(detailFrame(t0 + 10 * CALM_MS, true));
			assert.strictEqual(detailAt().at, 0);
			// Gone: the next game begins where a game begins - a phone's at
			// its lean step, a computer's at its top.
			done();
			done();
			detailFromBottom();
			assert.strictEqual(detailAt().at, phone ? 0 : 1);
			assert.strictEqual(leanNow(), phone);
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
		assert.deepEqual(sent, [512]);
		calls.length = 0;
		assert.isTrue(detailFrame(t0 + CALM_MS + 1000, true));
		assert.strictEqual(picturesAgain(), 1);
		assert.deepEqual(sent, [512, 640]);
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
		// A board the page can paint again (see letGo.ts): only the card's copy
		// let go of, for it to be painted and sent when it is next shown.
		const board = { width: 2088, height: 43, getContext: () => null };
		const c = board as unknown as HTMLCanvasElement;
		paintedAgain(c, () => {});
		sendPicture(gl, named("board"), c, () => sent.push(0));
		let dropped = 0;
		onCard(gl, c, () => {
			dropped += 1;
		});
		sentToCard(c);
		assert.strictEqual(c.width, 0);
		detailTest.phone(true);
		picturesAgain();
		assert.strictEqual(dropped, 1);
	});

	test("the card slow on what it draws: a step down on trial, kept, not climbed to again here", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			climb(t0, 3);
			assert.strictEqual(detailAt().at, 3);
			// (Alex's iPhone 16 Pro Max at the top step, 2026-12-19: the card
			// 18.5 ms a frame at 0.61 million pixels, fewer no faster.)
			const t1 = t0 + 4 * CALM_MS;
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
			// Faster for it: no higher this game - and nothing kept on the
			// device for the next.
			assert.isFalse(detailFrame(t1 + 10 * CALM_MS, true));
			assert.strictEqual(detailAt().at, 2);
			assert.strictEqual(kept.size, 0);
			// Still slow on what it draws there: a step further down, on trial.
			detailCardSlow(t1 + 11 * CALM_MS, 16.9, 0.42e6);
			assert.strictEqual(detailAt().at, 1);
			// Never below the step above the lean one (the lean step is for
			// memory).
			detailCardSlow(t1 + 12 * CALM_MS, 16.9, 0.42e6);
			assert.strictEqual(detailAt().at, 1);
			// The next game: from the lean step, all of it proven again.
			detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			climb(performance.now(), 3);
			assert.strictEqual(detailAt().at, 3);
		});
	});

	test("the card no faster a step down: not its detail - back up when quiet, not again this game", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			climb(t0, 3);
			assert.strictEqual(detailAt().at, 3);
			const t1 = t0 + 4 * CALM_MS;
			detailCardSlow(t1, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			assert.isTrue(detailFrame(t1 + 100, false));
			for (const at of [5000, 10_000, 15_000]) {
				detailCardReading(t1 + at, 18.2, 0.61e6);
			}
			assert.strictEqual(kept.size, 0);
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
			climb(t2, 3);
			assert.strictEqual(detailAt().at, 3);
			detailCardSlow(t2 + 3 * CALM_MS, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
		});
	});

	test("a step for anything else while one for the card is on trial: nothing judged, nothing kept", () => {
		storing((kept) => {
			detailTest.phone(true);
			const t0 = performance.now();
			climb(t0, 3);
			detailCardSlow(t0 + 4 * CALM_MS, 18.5, 0.61e6);
			assert.strictEqual(detailAt().at, 2);
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			assert.strictEqual(detailAt().at, 0);
			for (const at of [5000, 10_000, 15_000]) {
				detailCardReading(t0 + 4 * CALM_MS + at, 9, 0.61e6);
			}
			// (Nothing judged: the card's top this game as it was.)
			memoryTest.reset();
			climb(t0 + 5 * CALM_MS, 3);
			assert.strictEqual(detailAt().at, 3);
		});
	});

	test("a computer: the card's slow frames are no step of its", () => {
		storing((kept) => {
			detailTest.phone(false);
			detailCardSlow(performance.now(), 25, 2.6e6);
			assert.deepEqual(detailAt(), { at: 1, of: 2 });
			assert.strictEqual(kept.size, 0);
		});
	});

	test("nothing kept from a build before: what it kept taken off, a game begun lean", () => {
		storing((kept) => {
			for (const k of detailTest.keptOnce) {
				kept.set(k, JSON.stringify({ top: 0, of: 4, at: Date.now() }));
			}
			detailTest.reset();
			detailTest.phone(true);
			assert.strictEqual(kept.size, 0);
			const done = detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			climb(performance.now(), 3);
			assert.strictEqual(detailAt().at, 3);
			done();
		});
	});

	test("short of memory at a step, nothing built beside it: no higher this game, the next game proves it again", () => {
		storing((kept) => {
			detailTest.phone(true);
			const done = detailFromBottom();
			const t0 = performance.now();
			assert.strictEqual(detailAt().at, 0);
			assert.isTrue(leanNow());
			climb(t0, 2);
			assert.strictEqual(detailAt().at, 2);
			// (Ben's iPhone 15, 2026-12-20: short of memory a second after a
			// climb.)
			for (let at = 0; at < 1000; at += 150) {
				memoryTest.full(at);
			}
			assert.strictEqual(detailAt().at, 0);
			memoryTest.reset();
			// Calm, quiet, nothing built a long while: no higher than the step
			// below the one it was short at, this game.
			climb(t0 + 5 * CALM_MS, 4);
			assert.strictEqual(detailAt().at, 1);
			// Nothing kept on the device.
			assert.strictEqual(kept.size, 0);
			done();
			// The next game here: begun lean, its heads drawn plainly from
			// before its first frame - and climbing as far as it proves it can.
			const done2 = detailFromBottom();
			assert.strictEqual(detailAt().at, 0);
			assert.isTrue(leanNow());
			climb(performance.now(), 3);
			assert.strictEqual(detailAt().at, 3);
			done2();
		});
	});

	test("short of memory at the lean step itself, the game alone: no step up this game - not for its start's shortage", () => {
		vi.useFakeTimers({ toFake: ["performance"] });
		try {
			const short = () => {
				for (let at = 0; at < 1000; at += 150) {
					memoryTest.full(at);
				}
				memoryTest.reset();
			};
			detailTest.phone(true);
			const done = detailFromBottom();
			// (As it starts: what the start takes, not the step.)
			vi.advanceTimersByTime(3000);
			short();
			vi.advanceTimersByTime(CALM_MS);
			assert.isTrue(detailFrame(performance.now(), true));
			assert.strictEqual(detailAt().at, 1);
			done();
			// (Ben's iPhone 15, 2026-12-22: short 14 s after the last of its
			// building, up a step 21 s on, short again in two.)
			const done2 = detailFromBottom();
			vi.advanceTimersByTime(14_000);
			short();
			climb(performance.now() + CALM_MS, 3);
			assert.strictEqual(detailAt().at, 0);
			done2();
			// The next game proves it again.
			const done3 = detailFromBottom();
			climb(performance.now(), 3);
			assert.strictEqual(detailAt().at, 3);
			done3();
		} finally {
			vi.useRealTimers();
		}
	});

	test("a game's court gone: back at the step a game begins on, before the next game's is made", () => {
		detailTest.phone(true);
		const done = detailFromBottom();
		climb(performance.now(), 3);
		assert.strictEqual(detailAt().at, 3);
		assert.isTrue(detailNow().crowd);
		done();
		// (The next game's building, its people courtside, its pregame show
		// made for the lean step - nothing of the Blender crowd asked for.)
		assert.strictEqual(detailAt().at, 0);
		assert.isFalse(detailNow().crowd);
		// (Several courts up: no step climbed while they are, all of them at
		// the plainest. One of them gone, the last climbs as any game does.)
		const a = detailFromBottom();
		const b = detailFromBottom();
		climb(performance.now(), 2);
		assert.strictEqual(detailAt().at, 0);
		a();
		climb(performance.now(), 2);
		assert.strictEqual(detailAt().at, 2);
		b();
		assert.strictEqual(detailAt().at, 0);
		// (A computer's: its top, as every game of it begins.)
		detailTest.phone(false);
		const c = detailFromBottom();
		c();
		assert.strictEqual(detailAt().at, detailAt().of - 1);
	});

	test("short of memory with a game built beside the page, or no game up: the game's top as it was", () => {
		detailTest.phone(true);
		// (No game up: a picture of a team, say.)
		climb(performance.now(), 3);
		for (let at = 0; at < 1000; at += 150) {
			memoryTest.full(at);
		}
		memoryTest.reset();
		assert.strictEqual(detailAt().at, 0);
		climb(performance.now() + 2 * CALM_MS, 3);
		assert.strictEqual(detailAt().at, 3);
		const done = detailFromBottom();
		const building = buildWaits();
		detailFrame(performance.now(), false);
		assert.strictEqual(detailAt().at, 0);
		for (let at = 0; at < 1000; at += 150) {
			memoryTest.full(at);
		}
		memoryTest.reset();
		building();
		buildsWaitingClear();
		climb(performance.now() + 2 * CALM_MS, 3);
		assert.strictEqual(detailAt().at, 3);
		done();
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
			return canvas.width * canvas.height;
		};
		// (To the row and the column.)
		const near = 1.002;
		assert.isAtMost(px(), 0.6e6 * near);
		// (Not made finer than that by frames on time either.)
		res.top = 0;
		res.level = 0;
		assert.isAtMost(px(), 0.6e6 * near);
		climb(t0, 3);
		assert.isAbove(px(), 0.6e6);
		assert.isAtMost(px(), 0.8e6 * near);
	});

	test("a phone's frame as fine as the step has it, whatever its shape - and what is in it made no finer for it", () => {
		for (const [w, h, dpr] of [
			[390, 293, 3],
			[430, 323, 3],
			[360, 270, 3],
			[844, 390, 3],
			[932, 430, 3],
			[412, 309, 2.625],
			[375, 281, 2],
		] as const) {
			memoryTest.reset();
			detailTest.phone(true);
			tellHere({ dpr });
			const res = makeCardRes(0, false);
			const canvas = { width: 0, height: 0 } as Parameters<typeof sizeCard>[0];
			const { art } = sizeCard(canvas, { w, h }, res, { w: 0, h: 0 }, true);
			const all = w * h * dpr * dpr;
			const px = canvas.width * canvas.height;
			assert.isAtMost(px, 0.6e6 * 1.002);
			assert.isAtLeast(px, Math.min(all, 0.6e6) * 0.998);
			// (As if it had 1.8 of its pixels to each of the page's, or as many
			// as it has if that is fewer.)
			assert.closeTo(seenPx(100), 100 * Math.min(1, (1.8 * art) / dpr), 1e-6);
		}
		tellHere({ dpr: 1 });
		// (A computer's: its own.)
		sizeCard(
			{ width: 0, height: 0 },
			{ w: 390, h: 293 },
			makeCardRes(0, false),
			{ w: 0, h: 0 },
			false,
		);
		assert.strictEqual(seenPx(100), 100);
	});
});

// Up `n` steps, each at a quiet moment once it has been calm a while.
const climb = (t0: number, n: number) => {
	for (let i = 1; i <= n; i++) {
		detailFrame(t0 + i * (CALM_MS + 1000), true);
	}
};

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
