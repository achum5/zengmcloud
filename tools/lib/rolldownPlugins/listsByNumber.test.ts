import { rolldown } from "rolldown";
import { assert, describe, test } from "vitest";
import { listsByNumber } from "./listsByNumber.ts";
import { loopsApart } from "./loopsApart.ts";

const build = async (
	code: string,
	plugins = [loopsApart(), listsByNumber()],
) => {
	const bundle = await rolldown({
		input: "script",
		experimental: { nativeMagicString: true },
		plugins: [
			{
				name: "script",
				resolveId: (id) => (id === "script" ? id : null),
				load: (id) => (id === "script" ? code : null),
			},
			...plugins,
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

// Built as it is written, and by number: the same comes of both.
const same = async (code: string) => {
	const built = await build(code);
	const out = await run(built);
	assert.deepEqual(out, await run(await build(code, [])));
	assert.isAbove(out.length, 0);
	return built;
};

describe("lists gone through by number", () => {
	test("loops over arrays, and what they are changed to on the way", async () => {
		const built = await same(`
			export const out = [];
			const go = (xs, on) => {
				rows: for (const x of xs) {
					if (x === 2) continue;
					for (let y of [x, x * 10]) { y += 1; if (y === 5) continue rows; out.push(y); }
					if (x === 7) break;
					if (xs.length < 6) xs.push(on + x);
				}
			};
			go([1, 2, 3, 4], 5);
			go([, 1, undefined], 9);
			for (const x of new Float32Array([1.5, 2])) out.push(x);
			for (const { a, b: [c] } of [{ a: 1, b: [2] }]) out.push(a, c);
			const later = [];
			for (const x of [1, 2]) { const y = x; later.push(() => x + y); }
			for (const f of later) out.push(f());
			const none = () => { for (const x of [3, 4]) if (x > 3) return x; };
			out.push(none());
			for (const x of "a\u{1F3C0}b") out.push(x);
		`);
		assert.notMatch(built, /\bof\b/);
	});

	test("anything else asked for its next as the loop comes to it", async () => {
		await same(`
			export const out = [];
			const said = (s) => { out.push(s); return s; };
			function* some() { said("one"); yield 1; said("two"); yield 2; said("three"); yield 3; }
			for (const x of some()) { said("got " + x); if (x === 2) break; }
			const m = new Map([["a", 1], ["b", 2], ["c", 3]]);
			for (const [k, v] of m) { said(k + v); if (k === "a") { m.delete("b"); m.set("d", 4); } }
			for (const [i, x] of ["p", "q"].entries()) said(i + x);
			const s = new Set([1]);
			for (const x of s) { said(x); if (x < 5) s.add(x + 1); }
			for (const x of undefined ?? []) said(x);
			let thrown = 0;
			try { for (const x of null) said(x); } catch { thrown += 1; }
			try { const [a] = undefined; said(a); } catch { thrown += 1; }
			said(thrown);
		`);
	});

	test("taken apart by place: declared, handed over, in loops", async () => {
		const built = await same(`
			export const out = [];
			const f = (n) => [n, n + 1, n + 2];
			const [a, , b] = f(1), [c] = new Set([7, 8]), [d, e] = f(4).map(() => 0).concat([3]);
			out.push(a, b, c, d, e);
			let [g, h] = [[1, 2], [3, 4]].map(([p, q]) => p + q);
			g += h; out.push(g);
			out.push(...Object.entries({ x: 1 }).map(([k, v]) => ({ k, v })));
			out.push([[1, 2]].map(([p, q], i) => { const [r] = [p + q + i]; return r; }));
			function made([p, q]) { return () => p - q; }
			out.push(made([5, 3])());
			const [x = 4, [y], ...z] = [undefined, [6], 7, 8];
			out.push(x, y, z);
			for (const [p, q] of [[1], [2, 3]]) out.push([p, q]);
			out.push([[3, 1]].map(([p, q]) => [p, q].map((v) => [v]).map(([v]) => v)));
		`);
		assert.match(built, /=0;/);
	});

	test("a generator to be told of it as it is left: no build", async () => {
		let error;
		try {
			await build(
				"export const out = []; function* g() { try { yield 1; } finally { out.push(0); } } for (const x of g()) { out.push(x); break; }",
			);
		} catch (error_) {
			error = error_;
		}
		assert.match(String(error), /has a finally/);
	});
});
