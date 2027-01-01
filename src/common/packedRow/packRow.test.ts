import { assert, describe, test } from "vitest";
import { base64ToBytes, bytesToBase64 } from "../base64.ts";
import { isWhole, openRow, openRowFirst, packRow } from "./packRow.ts";
import {
	isStoredPacked,
	packStored,
	storedFromText,
	storedToText,
} from "./storedRow.ts";
import packedRows from "./packedRows.test.json" with { type: "json" };

const kept: { row: any; packed: string }[] = packedRows;

const packed = (row: object) => {
	const bytes = packRow(row);
	assert(bytes, "It couldn't be packed");
	return bytes;
};
const roundTrip = (row: object) => {
	assert.deepStrictEqual(openRow(packed(row)), row);
};

// The same numbers every time.
const randomizer = (seed: number) => () => {
	seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
	return seed / 2_147_483_648;
};

const WORDS = [
	"",
	"fga",
	"drb",
	"a longer one",
	"é",
	"\u{1F3C0}",
	"\ud800",
	"0",
];
const anything = (random: () => number, depth: number): unknown => {
	const kind = Math.floor(random() * (depth > 3 ? 10 : 14));
	switch (kind) {
		case 0:
			return WORDS[Math.floor(random() * WORDS.length)];
		case 1:
			return Math.floor(random() * 100);
		case 2:
			return Math.floor((random() - 0.5) * 2 ** 34);
		case 3:
			return random();
		case 4:
			return (random() - 0.5) * 1e6;
		case 5:
			return Math.round(random() * 1000) / 10;
		case 6:
			return random() < 0.5;
		case 7:
			return [null, undefined, Number.NaN, -0, Infinity, -Infinity][
				Math.floor(random() * 6)
			];
		case 8:
			return random() * 1e-300;
		case 9:
			return [2 ** 30, -(2 ** 30), 2 ** 31, 2 ** 53, 1e300, 5e-324][
				Math.floor(random() * 6)
			];
		case 10:
			return Array.from({ length: Math.floor(random() * 30) }, () =>
				anything(random, depth + 1),
			);
		case 11: {
			const first = Math.floor(random() * 50);
			return Object.fromEntries(
				Array.from({ length: 1 + Math.floor(random() * 40) }, (_, i) => [
					first + i * 3,
					anything(random, depth + 2),
				]),
			);
		}
		case 12:
			return Array.from({ length: Math.floor(random() * 200) }, (_, i) =>
				i % 3 === 0 ? i : Math.floor(random() * 9),
			);
		default:
			return Object.fromEntries(
				Array.from({ length: Math.floor(random() * 12) }, (_, i) => [
					random() < 0.8 ? `k${i}` : `${WORDS[i % WORDS.length]}${i}`,
					anything(random, depth + 1),
				]),
			);
	}
};

describe("packRow", () => {
	// Rows people's leagues are full of: a format can be added, but these have
	// to open for good.
	test("rows packed by the first version still open, and still pack the same", () => {
		assert(kept.length >= 5);
		for (const { row, packed: text } of kept) {
			const bytes = base64ToBytes(text);
			assert.deepStrictEqual(openRow(bytes), row);
			// (Key order too, which a file is written in.)
			assert.strictEqual(JSON.stringify(openRow(bytes)), JSON.stringify(row));
			assert.strictEqual(bytesToBase64(packed(row)), text);
		}
	});

	test("replays and box scores take a fraction of the room", () => {
		const times = ({ row, packed }: (typeof kept)[number]) =>
			JSON.stringify(row).length / ((packed.length * 3) / 4);
		assert.isAbove(times(kept.find(({ row }) => row.playByPlay)!), 12);
		assert.isAbove(times(kept.find(({ row }) => row.teams)!), 6);
	});

	test("anything else comes back exactly as it was", () => {
		const random = randomizer(7);
		for (let i = 0; i < 300; i++) {
			roundTrip({ gid: i, x: anything(random, 0), y: anything(random, 0) });
		}
	});

	test("the clocks, whatever they say", () => {
		roundTrip({
			playByPlay: [
				{ type: "a", clock: 720, shotClock: 24 },
				{ type: "b", clock: 700.25, shotClock: 4.2 },
				{ type: "a", clock: 700.25, shotClock: -0 },
				{ type: "a", clock: Infinity, shotClock: Infinity },
				{ type: "a", clock: Number.NaN, shotClock: 14 },
				{ type: "s", amt: 0.1 + 0.2, clock: 12 },
				{ type: "s", amt: 20.25 / 60, clock: "end", shotClock: null },
				{ type: "s", amt: Number.MIN_VALUE, clock: -5e9, shotClock: 1e300 },
				{ type: "s", amt: -Infinity, clock: undefined, shotClock: [1] },
			],
		});
	});

	test("the order of names is kept", () => {
		const row = { z: 1, a: { y: 2, b: 3 }, 5: "five", 2: "two" };
		assert.strictEqual(
			JSON.stringify(openRow(packed(row))),
			JSON.stringify(row),
		);
	});

	test("the row it was made from isn't changed", () => {
		const random = randomizer(3);
		const row = { list: Array.from({ length: 50 }, () => anything(random, 1)) };
		const before = structuredClone(row);
		packRow(row);
		assert.deepStrictEqual(row, before);
	});

	test("long lists can wait till they're asked for", () => {
		const row = {
			gid: 3,
			teams: [0, 1].map((i) => ({
				tid: i,
				players: Array.from({ length: 13 }, (_, j) => ({
					pid: i * 100 + j,
					pts: j,
				})),
				pts: 100 + i,
			})),
			short: [1, 2],
			day: 9,
		};
		const { row: first, missing, open } = openRowFirst(packed(row));
		assert.deepStrictEqual(Object.keys(first), Object.keys(row));
		assert.strictEqual(first.day, 9);
		assert.deepStrictEqual(first.short, [1, 2]);
		assert.strictEqual(first.teams[1].pts, 101);
		assert.deepStrictEqual(
			missing.map(({ parent, key }) => [first.teams.indexOf(parent), key]),
			[
				[0, "players"],
				[1, "players"],
			],
		);
		assert.deepStrictEqual(
			open(),
			row.teams.map(({ players }) => players),
		);
	});

	test("what isn't plain data isn't packed", () => {
		const gap = [1, 2, 3];
		delete gap[1];
		for (const x of [
			new Date(),
			new Uint8Array(4),
			new Map(),
			gap,
			Object.assign([1], { season: 2026 }),
			10n,
		]) {
			assert.strictEqual(packRow({ gid: 1, x }), undefined);
		}
	});

	test("a damaged one is known for it", () => {
		const row = packed({ gid: 1, list: [1.5, "a", { b: 2 }] });
		assert(isWhole(row));
		for (let i = 0; i < row.length; i++) {
			const damaged = row.slice();
			damaged[i]! ^= 16;
			assert(!isWhole(damaged));
			assert.throws(() => openRow(damaged));
		}
		assert(!isWhole(row.subarray(0, -1)));
		assert(!isWhole(new Uint8Array(0)));
	});

	test("as text and back, and nothing else is taken for one", () => {
		const row = { gid: 1, season: 2026, list: [1.5, "a", { b: 2 }] };
		const stored = packStored(row, ["gid", "season"]);
		assert(isStoredPacked(stored));
		const text = storedToText(stored);
		assert.strictEqual(typeof text.packedRow, "string");
		assert.deepStrictEqual(storedFromText(text), stored);
		assert.throws(() =>
			storedFromText({ ...text, packedRow: text.packedRow.slice(4) }),
		);
		// (A recap reel's own.)
		for (const packed of ["N4Ig$-not letters of ours", new Uint8Array(3)]) {
			const reel = { gid: 1, packed };
			assert(!isStoredPacked(reel));
			assert.strictEqual(storedFromText(reel), reel);
		}
	});

	test("nothing carries over from one row to the next", () => {
		const a = { gid: 1, words: ["x", "y", "x"], n: 1.25 };
		const once = packed(a);
		packed({ gid: 2, words: ["y", "z"], m: { 1: 1.25 } });
		assert.throws(() => openRow(once.subarray(0, 8)));
		assert.deepStrictEqual(packed(a), once);
	});
});
