import { rolldown } from "rolldown";
import { assert, describe, test } from "vitest";
import { loopsApart, topLevelLoops } from "./loopsApart.ts";

const build = async (code: string) => {
	const bundle = await rolldown({
		input: "script",
		experimental: { nativeMagicString: true },
		plugins: [
			{
				name: "script",
				resolveId: (id) => (id === "script" ? id : null),
				load: (id) => (id === "script" ? code : null),
			},
			loopsApart(),
		],
	});
	const { output } = await bundle.generate({
		format: "es",
		minify: true,
		charset: "ascii",
	});
	return output[0].code;
};

// What the built script exports as `out`.
const run = async (code: string) =>
	(await import(`data:text/javascript,${encodeURIComponent(code)}`)).out;

describe("a script's loops, in functions of their own", () => {
	test("none left at the top level, and the script does the same", async () => {
		const code = await build(`
			const icon = "\u{1F3C0}";
			export const out = [icon];
			for (let i = 0; i < 3; i++) out.push(i);
			for (const [a, b] of Object.entries({ x: 1, y: 2 })) {
				for (const c of [a, b]) out.push(c);
			}
			let n = 0;
			while (n < 5) { n += 1; if (n === 3) break; }
			out.push(n);
			if (out.length > 0) for (const k in { z: 1 }) out.push(k);
			do { n -= 1; } while (n > 0)
			rows: for (const r of [1, 2]) {
				for (const c of [1, 2]) { if (c === 2) continue rows; out.push(r + c); }
			}
			out.push(n);
		`);
		assert.deepEqual(topLevelLoops(code), []);
		assert.deepEqual(await run(code), [
			"\u{1F3C0}",
			0,
			1,
			2,
			"x",
			1,
			"y",
			2,
			3,
			"z",
			2,
			3,
			0,
		]);
	});

	test("one that has to stay where it is does", async () => {
		const code = await build(`
			export const out = [];
			for (const x of [0, 1, 2]) out.push(await x);
			for (const x of [1, 2]) out.push(await x);
			for await (const x of [3]) out.push(x);
		`);
		assert.deepEqual(await run(code), [0, 1, 2, 1, 2, 3]);
	});

	test("a loop's `var`s are still seen after it", async () => {
		const code = await build(`
			export const out = [];
			for (var i = 0, n; i < 3; i++) { var twice = i * 2, none; out.push(twice); }
			for (var k in { a: 1, b: 2 }) out.push(k);
			for (var [x] of [[7]]) out.push(x);
			out.push(i, n, twice, none, k, x);
		`);
		assert.deepEqual(await run(code), [
			0,
			2,
			4,
			"a",
			"b",
			7,
			3,
			undefined,
			4,
			undefined,
			"b",
			7,
		]);
		// (Only the one that takes its `var` apart is left.)
		assert.strictEqual(topLevelLoops(code).length, 0);
		assert.strictEqual((code.match(/=>{for/g) ?? []).length, 2);
	});

	test("a loop inside one that has to stay is still put apart", () => {
		const found = topLevelLoops(
			"for (const i of [1]) { await i; for (let j = 0; j < 9; j++) f(j); }",
		);
		assert.strictEqual(found.length, 1);
	});

	test("loops in functions are left alone", () => {
		assert.deepEqual(
			topLevelLoops(
				"const f = () => { for (;;) {} }; class A { m() { for (;;) {} } }",
			),
			[],
		);
	});
});
