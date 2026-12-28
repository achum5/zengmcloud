import { assert, describe, test } from "vitest";
import { foldRow, glimpse, isFolded, kindOf } from "./foldedRows.ts";
import { likeOf, openText, packText } from "./smallText.ts";

describe("text kept small", () => {
	test("comes back as it was, whatever it is packed after", () => {
		let seed = 7;
		const random = () => {
			seed = (seed * 16807) % 2147483647;
			return seed / 2147483647;
		};
		const words = [
			'{"pts":',
			"0,",
			'"fgMax":[12,3456],',
			"é",
			"日本",
			"🏀",
			"}",
		];
		const make = (n: number) =>
			Array.from({ length: n }, () =>
				random() < 0.1
					? String(random())
					: words[Math.floor(random() * words.length)],
			).join("");
		const likes = ["", "abc", make(40), make(9000)].map(likeOf);
		const texts = ["", "a", "abcd", "a".repeat(70_000), make(30_000)];
		for (let i = 0; i < 150; i++) {
			texts.push(make(Math.floor(random() * 400)));
		}
		for (const like of likes) {
			for (const text of texts) {
				assert.strictEqual(openText(packText(text, like), like.bytes), text);
			}
		}
	});

	test("a row like the one before takes a few bytes", () => {
		const row = (pts: number) =>
			JSON.stringify({ gp: 70, min: 2100, pts, trb: 410, ast: 212, stl: 40 });
		assert(packText(row(1507), likeOf(row(990))).length < 25);
	});
});

const player = () => ({
	pid: 3,
	tid: 1012,
	stats: [{ season: 2026, pts: 12.5, ptsMax: [31, 77] }],
	ratings: [{ ovr: 40, skills: ["3"] }],
	value: 41,
	face: { id: "é" },
});
const PARTS = ["stats", "ratings", "face", "salaries"];

describe("rows folded up", () => {
	test("nobody can tell", () => {
		const plain = player();
		const uses: ((p: any) => unknown)[] = [
			(p) => p.stats[0].pts,
			(p) => JSON.stringify(p),
			(p) => structuredClone(p),
			(p) => ({ ...p }),
			(p) => Object.keys(p),
			(p) => Object.entries(p),
			(p) => Object.hasOwn(p, "stats") && "face" in p,
			(p) => Object.assign({}, p),
			(p) => {
				p.stats.push({ season: 2027 });
				return { ...p };
			},
			(p) => {
				p.stats = [];
				return { ...p };
			},
			(p) => {
				delete p.ratings;
				return { ...p };
			},
		];
		for (const use of uses) {
			const row = player();
			assert(foldRow(row, kindOf(PARTS)));
			assert(isFolded(row));
			assert.strictEqual(row.value, 41);
			assert(isFolded(row));
			assert.deepStrictEqual(use(row), use(structuredClone(plain)));
		}
	});

	test("opened, it is a plain row, and can be folded again as it is then", () => {
		const row = player();
		const kind = kindOf(PARTS);
		foldRow(row, kind);
		const { stats } = row;
		assert(!isFolded(row));
		assert.strictEqual(row.stats, stats);
		stats[0]!.pts = 99;
		assert(foldRow(row, kind));
		assert(!foldRow(row, kind));
		assert.strictEqual(row.stats[0]!.pts, 99);
	});

	test("a glimpse leaves it folded, and an empty part is never folded", () => {
		const row = { ...player(), awards: [] };
		foldRow(row, kindOf([...PARTS, "awards"]));
		assert.deepStrictEqual(glimpse(row, "stats"), player().stats);
		assert.deepStrictEqual(row.awards, []);
		assert.strictEqual(glimpse(row, "value"), 41);
		assert(isFolded(row));
	});

	test("any text comes back, half a character too", () => {
		const row = { ...player(), relatives: ["\ud83c", "\udfc0", "🏀\u0000"] };
		const before = structuredClone(row);
		assert(foldRow(row, kindOf(["relatives"])));
		assert.deepStrictEqual(row, before);
	});

	test("what JSON can't say stays as it is", () => {
		for (const odd of [
			undefined,
			Number.NaN,
			Infinity,
			-0,
			new Date(),
			Array(2),
			Object.assign([{}], { a: 1 }),
			new Uint8Array(2),
		]) {
			const row = { ...player(), stats: [{ odd }] };
			assert(!foldRow(row, kindOf(PARTS)));
			assert(!isFolded(row));
			assert(Object.is(row.stats[0]!.odd, odd));
		}
		assert(!foldRow({ pid: 3, stats: null }, kindOf(PARTS)));
	});
});
