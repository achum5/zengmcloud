import { assert, test } from "vitest";
import { decompressSerialized, deserializeChangeset } from "../serialize.ts";
import { firstPart, queuePieces } from "./payloadParts.ts";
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

test("a change that fits goes up whole, as it is", async () => {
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
	assert.deepStrictEqual(part.changes, changes);
	assert.deepStrictEqual(part.rest, []);
	assert.deepStrictEqual(await unpack(part.serialized), changes);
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

test("a change much bigger than a piece is cut into pieces, settings last", () => {
	const setting = {
		store: "gameAttributes" as any,
		id: "season",
		type: "put" as const,
		value: { key: "season", value: 2025 },
	};
	const changes = [
		setting,
		...Array.from({ length: 30 }, (_, i) => record(i, 20)),
	];
	assert.isUndefined(queuePieces(changes, 100_000));
	const pieces = queuePieces(changes, 1000)!;
	assert.ok(pieces.length > 2);
	for (const piece of pieces.slice(0, -1)) {
		assert.ok(JSON.stringify(piece).length <= 1000 + 2 * piece.length);
	}
	assert.deepStrictEqual(pieces.flat(), [...changes.slice(1), setting]);
});
