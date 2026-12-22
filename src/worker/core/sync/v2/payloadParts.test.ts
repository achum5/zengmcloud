import { assert, test } from "vitest";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import { firstPart, packPiece, queuePieces } from "./payloadParts.ts";
import type { SyncChange } from "../changeset.ts";

const record = (pid: number, length: number) => ({
	store: "players" as any,
	id: pid,
	type: "put" as const,
	value: {
		pid,
		bio: Array.from({ length }, () => Math.random().toString(36).slice(2)).join(
			"",
		),
	},
});

const unpack = async (serialized: string) =>
	deserializeChangeset(await decompressSerialized(serialized)).changes;

test("a change that fits goes up whole, settings last", async () => {
	const changes = [
		{
			store: "gameAttributes" as any,
			id: "season",
			type: "put" as const,
			value: { key: "season", value: 2025 },
		},
		record(1, 5),
	];
	const part = await firstPart(changes, 100_000);
	assert.deepStrictEqual(part.changes, [changes[1]!, changes[0]!]);
	assert.deepStrictEqual(part.rest, []);
	assert.deepStrictEqual(await unpack(part.serialized), part.changes);
});

test("one record bigger than the limit goes up alone", async () => {
	const changes = [record(1, 200), record(2, 2)];
	const part = await firstPart(changes, 500);
	assert.deepStrictEqual(part.changes, [changes[0]!]);
	assert.deepStrictEqual(part.rest, [changes[1]!]);
	const alone = await firstPart([changes[0]!], 500);
	assert.deepStrictEqual(alone.rest, []);
});

test("parts stay under the limit and cover every record once", async () => {
	const changes = Array.from({ length: 40 }, (_, i) => record(i, 20));
	let rest: SyncChange[] = changes;
	const seen = [];
	let parts = 0;
	while (rest.length > 0) {
		const part = await firstPart(rest, 4000);
		assert.ok(part.serialized.length <= 4000);
		assert.deepStrictEqual(await unpack(part.serialized), part.changes);
		seen.push(...part.changes);
		rest = part.rest;
		parts += 1;
	}
	assert.deepStrictEqual(seen, changes);
	assert.ok(parts > 1);
});

const setting = {
	store: "gameAttributes" as any,
	id: "season",
	type: "put" as const,
	value: { key: "season", value: 2025 },
};

test("a change bigger than a piece is cut into pieces, settings last", async () => {
	const changes = [
		setting,
		...Array.from({ length: 30 }, (_, i) => record(i, 20)),
	];
	assert.deepStrictEqual(
		queuePieces(changes).map((piece) => piece.changes),
		[changes],
	);
	const pieces = queuePieces(changes, { results: 1000, keepsakes: 1000 });
	assert.ok(pieces.length > 2);
	for (const piece of pieces.slice(0, -1)) {
		assert.ok(JSON.stringify(piece.changes).length <= 1100);
	}
	assert.deepStrictEqual(
		pieces.flatMap((piece) => piece.changes),
		[...changes.slice(1), setting],
	);
	for (const piece of pieces) {
		assert.deepStrictEqual(
			await unpack((await packPiece(piece))!),
			piece.changes,
		);
	}
	assert.isUndefined(await packPiece(pieces[0]!, 100));
});

test("a night's results go before its replays, a game still being shown live with its result", () => {
	const replay = (gid: number, liveAt?: number) => ({
		store: "liveGamePlayByPlay" as any,
		id: gid,
		type: "put" as const,
		value: { ...record(gid, 20).value, gid, ...(liveAt ? { liveAt } : {}) },
	});
	const game = (gid: number) => ({ ...record(gid, 5), store: "games" as any });
	const changes = [
		replay(1),
		game(1),
		setting,
		replay(2, 1000),
		game(2),
		replay(3),
		game(3),
	];
	const [results, ...keepsakes] = queuePieces(changes, {
		results: 900,
		keepsakes: 300,
	});
	assert.deepStrictEqual(results!.changes, [
		changes[1]!,
		changes[3]!,
		changes[4]!,
		changes[6]!,
		setting,
	]);
	assert.deepStrictEqual(
		keepsakes.map((piece) => [piece.keepsakes, piece.changes]),
		[
			[true, [changes[0]!]],
			[true, [changes[5]!]],
		],
	);
});
