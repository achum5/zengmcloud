import { assert, describe, test } from "vitest";
import type { SyncChange } from "../changeset.ts";
import { applyPatch, type PatchSet } from "../fieldPaths.ts";
import { onePerRecord } from "./onePerRecord.ts";

const put = (value: object, more: object = {}, id = 1) =>
	({ store: "players", id, type: "put", value, ...more }) as SyncChange;
// As one comes from the room.
const patch = (sets: PatchSet[], id = 1) =>
	({ store: "players", id, type: "put", patch: sets }) as SyncChange;
const gone = { store: "players", id: 1, type: "delete" } as SyncChange;

describe("a version holds each record once", () => {
	test("as it came, when it does", () => {
		const changes = [put({ pid: 1 }), put({ pid: 2 }, {}, 2)];
		assert.strictEqual(onePerRecord(changes), changes);
	});

	test("a game and then an edit: the record as the edit left it", () => {
		const after = { pid: 1, stats: [{ gp: 1 }], rosterOrder: 4 };
		assert.deepEqual(
			onePerRecord([
				patch([[["stats", 0], { gp: 1 }]]),
				put({ pid: 2 }, {}, 2),
				put(after, { paths: [["rosterOrder"]] }),
			]),
			[put({ pid: 2 }, {}, 2), put(after)],
		);
	});

	test("an edit and then a game: the edited record with the game on it", () => {
		assert.deepEqual(
			onePerRecord([
				put({ pid: 1, stats: [], note: "x" }, { paths: [["note"]] }),
				patch([[["stats", 0], { gp: 1 }]]),
			]),
			[put({ pid: 1, stats: [{ gp: 1 }], note: "x" })],
		);
	});

	test("two games: both patches, one after the other", () => {
		const [change] = onePerRecord([
			patch([[["stats", 0], { gp: 1, min: 20 }]]),
			patch([[["stats", 0, "gp"], 2]]),
		]) as [SyncChange];
		assert(change.type === "put" && change.patch);
		assert.deepEqual(applyPatch({ pid: 1, stats: [] }, change.patch), {
			pid: 1,
			stats: [{ gp: 2, min: 20 }],
		} as any);
	});

	test("gone in the end is gone, and back in the end is back", () => {
		assert.deepEqual(onePerRecord([put({ pid: 1 }), gone]), [gone]);
		assert.deepEqual(onePerRecord([gone, put({ pid: 1 })]), [put({ pid: 1 })]);
	});
});
