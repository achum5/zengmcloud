import { assert, beforeAll, describe, test, vi } from "vitest";

// THE SAME GAME ON EVERY DEVICE, by what the code asks for (see sameMath.ts):
// quick, and on its own here, so that it is run - sameGame.test.ts, which
// stages the games and holds them against each other, takes many minutes.
// Before a push, too: tools/sameMathOnly.ts.
// (A tool's, read in as one: not the page's code.)
let checkStaging: () => { files: number; found: string[] };
let told: (src: string) => string[];
beforeAll(async () => {
	const tool = await import(
		/* @vite-ignore */ new URL(
			"../../../../../tools/sameMathOnly.ts",
			import.meta.url,
		).href
	);
	checkStaging = tool.checkStaging;
	told = (src) => tool.notShared("/some/file.ts", src);
});

describe("3D: staged in the shared math alone", () => {
	test("no clock, no dice, no math of the browser's own", () => {
		const { files, found } = checkStaging();
		assert.isAbove(files, 100);
		assert.deepEqual(found, []);
	});

	test("told when there is some", () => {
		for (const src of [
			"const f = (x: number) => x ** 1.5;",
			"const f = (x: number, on: number) => x ** on;",
			"const f = (x: number) => (x **= 3);",
			"const f = (x: number) => 2 ** 0.5 * x;",
			"const f = (x: number) => Math.pow(x, 2);",
			"const f = (x: number) => Math.log1p(x);",
			"const f = (x: number) => Math.cbrt(x);",
			"const f = () => Math.random();",
			"const f = () => performance.now() + Date.now();",
			"const f = () => new Date();",
			"const SIDE = Math.sin(0.3);",
			"const f = (x: number) =>\n\tx **\n\t// (So much.)\n\t1.5;",
		]) {
			assert.isNotEmpty(told(src), src);
		}
		for (const src of [
			"const f = (x: number) => x ** 2 + Math.hypot(x, 1);",
			"const MB = 2 ** 20; const f = (e: number) => 2 ** (e - 15);",
			"const SIDE = sameEverywhere(() => Math.sin(0.3));",
			"// Math.log1p(x), once\nconst R = Math.sqrt(2) * Math.PI;",
			'const f = () => "Math.cbrt(2)";',
		]) {
			assert.deepEqual(told(src), [], src);
		}
	});

	// (What a file works out as it is first read - a table of sines, say -
	// is worked out before anybody stages: in the browser's own, and kept.)
	test("nothing worked out in the browser's own as the files are read in", async () => {
		const asked = new Set<string>();
		const own = new Map<string, unknown>();
		for (const name of "sin cos tan asin acos atan atan2 exp expm1 tanh log log2 log10 log1p cbrt sinh cosh hypot pow".split(
			" ",
		)) {
			const f = (Math as any)[name];
			own.set(name, f);
			(Math as any)[name] = (...a: number[]) => {
				const at = new Error("at").stack!.split("\n");
				asked.add(`${name} ${at.slice(2, 6).join("")}`);
				return f(...a);
			};
		}
		try {
			vi.resetModules();
			await import("./director.ts");
			await import("./shotSpots.ts");
			await import("./parts.ts");
			await import("./starts.ts");
		} finally {
			for (const [name, f] of own) {
				(Math as any)[name] = f;
			}
		}
		assert.deepEqual([...asked].slice(0, 20), []);
	}, 60_000);
});
