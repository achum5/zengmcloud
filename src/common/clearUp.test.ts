import { afterEach, assert, test, vi } from "vitest";

afterEach(() => {
	vi.unstubAllGlobals();
	vi.resetModules();
});

const SAFARI =
	"Mozilla/5.0 (iPhone; CPU iPhone OS 18_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.2 Mobile/15E148 Safari/604.1";
const CHROME =
	"Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Mobile Safari/537.36";

// A browser whose clear-ups come every `each` MB made: a quick one, which
// only takes what was let go of at once, then one through all of it, and so on.
const browser = (userAgent: string, each: number) => {
	// (Loaded already, by the tests' setup.)
	vi.resetModules();
	const tells: (() => void)[] = [];
	let made = 0;
	let clears = 0;
	vi.stubGlobal("navigator", { userAgent });
	vi.stubGlobal(
		"FinalizationRegistry",
		class {
			tell: (held: unknown) => void;
			constructor(tell: (held: unknown) => void) {
				this.tell = tell;
			}
			register(_: object, held: unknown) {
				tells.push(() => {
					this.tell(held);
				});
			}
		},
	);
	vi.stubGlobal(
		"ArrayBuffer",
		class {
			constructor(bytes: number) {
				made += bytes / (1 << 20);
				if (made >= each * (clears + 1)) {
					clears += 1;
					tells.shift()?.();
				}
			}
		},
	);
	return { made: () => made, clears: () => clears };
};

test("Safari: made to clear up through all of it, and no more made than that takes", async () => {
	const seen = browser(SAFARI, 32);
	const { clearsThrough } = await import("./clearUp.ts");
	assert.isTrue(await clearsThrough().done);
	assert.strictEqual(seen.clears(), 2);
	assert.strictEqual(seen.made(), 64);
});

test("stopped: nothing more made", async () => {
	const seen = browser(SAFARI, 1e9);
	const { clearsThrough } = await import("./clearUp.ts");
	const clearing = clearsThrough();
	clearing.stop();
	assert.isFalse(await clearing.done);
	assert.isAtMost(seen.made(), 8);
});

test("Chrome clears up by itself: nothing made", async () => {
	const seen = browser(CHROME, 32);
	const { clearsThrough } = await import("./clearUp.ts");
	assert.isFalse(await clearsThrough().done);
	assert.strictEqual(seen.made(), 0);
});
