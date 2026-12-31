import { assert, describe, test } from "vitest";
import { fileStream } from "../../../common/fileStream.ts";
import { leagueFileRows, type LeagueFileRow } from "./leagueFileRows.ts";
import { decompressStreamIfNecessary } from "./leagueFileStream.ts";

// The file cut into pieces of these sizes, so that every kind of value is
// cut in two somewhere.
const inPieces = (text: string | Uint8Array, size: number) => {
	const bytes =
		typeof text === "string" ? new TextEncoder().encode(text) : text;
	let i = 0;
	return new ReadableStream<Uint8Array>({
		pull(controller) {
			if (i >= bytes.length) {
				controller.close();
				return;
			}
			controller.enqueue(bytes.slice(i, i + size));
			i += size;
		},
	});
};

const readAll = async (
	stream: ReadableStream<Uint8Array>,
	options?: Parameters<typeof leagueFileRows>[1],
) => {
	const rows: LeagueFileRow[] = [];
	for await (const batch of leagueFileRows(stream, options)) {
		rows.push(...batch);
	}
	return rows;
};

const league = {
	version: 111,
	meta: { name: String.raw`My "league" \ of {braces} [and] ünïcödé 🏀` },
	startingSeason: 2026,
	players: [
		{ pid: 0, firstName: "A\nB", ratings: [{ ovr: 50 }, { ovr: -1.5e3 }] },
		{ pid: 1, firstName: "]}", empty: {}, none: [], x: null, y: true },
	],
	events: [],
	games: [{ gid: 3 }],
	gameAttributes: { season: 2026, numGames: null },
	unheardOf: { a: [1, 2, { b: "}" }] },
	scalars: [1, "two", null, false, [3]],
};

const expected = [
	["version", 111],
	["meta", league.meta],
	["startingSeason", 2026],
	["players", league.players[0]],
	["players", league.players[1]],
	["games", league.games[0]],
	["gameAttributes", league.gameAttributes],
	["unheardOf", league.unheardOf.a],
	...league.scalars.map((x) => ["scalars", x]),
];

describe("leagueFileRows", () => {
	for (const [name, text] of [
		["on one line", JSON.stringify(league)],
		["indented", JSON.stringify(league, null, 2)],
		[
			"with a byte order mark",
			`\ufeff${JSON.stringify(league, null, "\t")}\r\n`,
		],
	] as const) {
		test(`every row, wherever the file is cut: ${name}`, async () => {
			for (const size of [1, 2, 3, 7, 64, 1_000_000]) {
				const rows = await readAll(inPieces(text, size));
				assert.deepStrictEqual(
					rows.map((row) => [row.key, row.value]),
					expected,
					`pieces of ${size}`,
				);
			}
		});
	}

	test("stores nobody asked for are gone over, and counted", async () => {
		const keys: string[] = [];
		const keyBytes: Record<string, number> = {};
		const rows = await readAll(inPieces(JSON.stringify(league), 5), {
			keysToRead: (key) => key === "games",
			onKey: (key) => {
				keys.push(key);
			},
			keyBytes,
		});
		assert.deepStrictEqual(
			rows.map((row) => row.key),
			["version", "meta", "startingSeason", "games", "gameAttributes"],
		);
		// (Not "events", which is empty, nor "unheardOf", which isn't a list.)
		assert.deepStrictEqual(
			keys,
			Object.keys(league).filter(
				(key) => key !== "events" && key !== "unheardOf",
			),
		);
		assert.closeTo(keyBytes.players!, JSON.stringify(league.players).length, 2);
	});

	test("only the first few of a store's rows", async () => {
		const keyBytes: Record<string, number> = {};
		const many = Array.from({ length: 10 }, (_, gid) => ({ gid }));
		const rows = await readAll(
			inPieces(JSON.stringify({ games: many, events: many }), 5),
			{ keysToRead: (key) => key === "games" && "few", keyBytes },
		);
		assert.deepStrictEqual(
			rows.map((row) => row.value),
			many.slice(0, 3),
		);
		assert.strictEqual(keyBytes.games, keyBytes.events);
	});

	test("a row's size is its text's", async () => {
		const rows = await readAll(inPieces(JSON.stringify(league), 9));
		const row = rows.find((row) => row.key === "players")!;
		assert.strictEqual(row.bytes, JSON.stringify(league.players[0]).length);
	});

	test("rows come in batches, not all at once", async () => {
		const text = JSON.stringify({
			events: Array.from({ length: 5000 }, (_, eid) => ({
				eid,
				text: "x".repeat(1000),
			})),
		});
		let batches = 0;
		let rows = 0;
		for await (const batch of leagueFileRows(inPieces(text, 10_000_000))) {
			batches += 1;
			rows += batch.length;
			assert.isBelow(batch.length, 600);
		}
		assert.strictEqual(rows, 5000);
		assert.isAbove(batches, 8);
	});

	const fails = async (text: string, message: RegExp) => {
		for (const size of [1, 4, 1000]) {
			let error: Error | undefined;
			try {
				await readAll(inPieces(text, size));
			} catch (error_) {
				error = error_ as Error;
			}
			assert.match(error?.message ?? "no error", message, `${text} ${size}`);
		}
	};

	test("a file cut short, or not a league file, says so", async () => {
		const text = JSON.stringify(league);
		for (const length of [1, 10, 30, 100, 200, text.length - 1]) {
			await fails(text.slice(0, length), /ends too early/);
		}
		await fails("", /is empty/);
		await fails("[1]", /valid JSON/);
		await fails("<!DOCTYPE html>", /valid JSON/);
		await fails('{"games": [{"gid": 1} {"gid": 2}]}', /valid JSON.*games/);
		await fails('{"games": [{"gid": 1},]}', /valid JSON.*games/);
		await fails('{"games": [{"gid": nope}]}', /valid JSON.*games/);
		await fails('{"version": 1,}', /valid JSON/);
		await fails('{"version" 1}', /valid JSON/);
		await fails('{"version": 1} x', /valid JSON/);
	});
});

const gzip = async (text: string) =>
	new Uint8Array(
		await new Response(
			new Blob([text]).stream().pipeThrough(new CompressionStream("gzip")),
		).arrayBuffer(),
	);

describe("decompressStreamIfNecessary", () => {
	const text = JSON.stringify(league);

	test("compressed or not, the same rows", async () => {
		const compressed = await gzip(text);
		for (const file of [text, compressed]) {
			for (const size of [1, 2, 5, 100_000]) {
				const rows = await readAll(
					await decompressStreamIfNecessary(inPieces(file, size)),
				);
				assert.lengthOf(rows, expected.length);
			}
		}
	});

	test("a compressed file cut short says so", async () => {
		const compressed = await gzip(text);
		let error: Error | undefined;
		try {
			await readAll(
				await decompressStreamIfNecessary(
					inPieces(compressed.slice(0, -20), 50),
				),
			);
		} catch (error_) {
			error = error_ as Error;
		}
		assert.match(error?.message ?? "no error", /damaged or incomplete/);
	});
});

describe("fileStream", () => {
	test("the whole file, in order, in small pieces", async () => {
		const bytes = new Uint8Array(9_500_000);
		for (let i = 0; i < bytes.length; i++) {
			bytes[i] = (i * 31) % 251;
		}
		let position = 0;
		for await (const piece of fileStream(new Blob([bytes])) as any) {
			assert.isAtMost(piece.length, 256 * 1024);
			assert.strictEqual(piece[0], bytes[position]);
			assert.strictEqual(piece.at(-1), bytes[position + piece.length - 1]);
			position += piece.length;
		}
		assert.strictEqual(position, bytes.length);
	});

	test("nothing more is read than was asked for", async () => {
		let read = 0;
		const file = {
			size: 1e10,
			slice: (start: number, end: number) => ({
				arrayBuffer: async () => {
					read += end - start;
					return new ArrayBuffer(end - start);
				},
			}),
		};
		const reader = fileStream(file as any).getReader();
		await reader.read();
		await new Promise((resolve) => {
			setTimeout(resolve, 20);
		});
		assert.isAtMost(read, 4 * 1024 * 1024);
	});
});
