import { assert, describe, test } from "vitest";
import type { SyncChange } from "../changeset.ts";
import type { ChangesetEntry } from "../types.ts";
import {
	inRoomAfter,
	isMove,
	recordKey,
	turnedDownMoves,
	turnedDownText,
} from "./moves.ts";

// Which of this device's waiting moves can still stand once the room has given
// one of their players or picks to somebody else.

type Entry = Omit<ChangesetEntry, "seq">;

const entry = (
	id: string,
	changes: SyncChange[],
	before?: Record<string, unknown>,
): Entry => ({
	id,
	authorId: "me",
	action: "main.something",
	changeset: { changes },
	...(before ? { before } : {}),
});

const contract = { amount: 1000, exp: 2027 };
const player = (pid: number, tid: number, more: object = {}) => ({
	pid,
	tid,
	contract,
	rosterOrder: 3,
	firstName: "Player",
	lastName: String(pid),
	...more,
});

const signs = (id: string, pid: number, tid: number): Entry =>
	entry(
		id,
		[
			{
				store: "players",
				id: pid,
				type: "put",
				value: player(pid, tid),
				paths: [["tid"], ["rosterOrder"]],
			},
			{
				store: "events",
				id: 900 + pid,
				type: "put",
				value: { eid: 900 + pid },
			},
		],
		{
			[recordKey("players", pid)]: player(pid, -1),
			[recordKey("events", 900 + pid)]: null,
		},
	);

const room = (...rows: any[]) =>
	new Map(rows.map((row) => [recordKey("players", row.pid), row]));

const ids = (out: { entry: Entry }[]) => out.map((move) => move.entry.id);

describe("isMove", () => {
	const before = {
		"players:1": player(1, 4),
		"draftPicks:5": { dpid: 5, tid: 2 },
	};
	const put = (store: "players" | "draftPicks", id: number, value: any) =>
		[{ store, id, type: "put", value }] as SyncChange[];

	test("a new team, a new contract, a pick given away or used", () => {
		assert.isTrue(isMove(put("players", 1, player(1, 7)), before));
		assert.isTrue(
			isMove(
				put("players", 1, player(1, 4, { contract: { amount: 5, exp: 2030 } })),
				before,
			),
		);
		assert.isTrue(isMove(put("draftPicks", 5, { dpid: 5, tid: 3 }), before));
		assert.isTrue(
			isMove([{ store: "draftPicks", id: 5, type: "delete" }], before),
		);
	});

	test("not a lineup, nor a player who wasn't there", () => {
		assert.isFalse(
			isMove(put("players", 1, player(1, 4, { rosterOrder: 0 })), before),
		);
		assert.isFalse(
			isMove(put("players", 2, player(2, -2)), { "players:2": null }),
		);
	});
});

describe("turnedDownMoves", () => {
	test("a free agent somebody else signed first", () => {
		const mine = signs("mine", 1, 4);
		const { out } = turnedDownMoves([mine], room(player(1, 9)));
		assert.deepEqual(ids(out), ["mine"]);
		assert.strictEqual(out[0]!.now!.tid, 9);
	});

	test("one the room wrote something else about stays", () => {
		const mine = signs("mine", 1, 4);
		const { out, cut } = turnedDownMoves(
			[mine],
			room(player(1, -1, { injury: { type: "Knee", gamesRemaining: 9 } })),
		);
		assert.lengthOf(out, 0);
		assert.strictEqual(cut.size, 0);
	});

	test("a move of a player the first one had brought goes with it, any other stays", () => {
		const signing = signs("signing", 1, 4);
		const trade = entry(
			"trade",
			[
				{
					store: "players",
					id: 1,
					type: "put",
					value: player(1, 7),
					paths: [["tid"]],
				},
				{
					store: "players",
					id: 2,
					type: "put",
					value: player(2, 4),
					paths: [["tid"]],
				},
			],
			{ "players:1": player(1, 4), "players:2": player(2, 7) },
		);
		const release = entry(
			"release",
			[
				{
					store: "players",
					id: 3,
					type: "put",
					value: player(3, -1),
					paths: [["tid"]],
				},
			],
			{ "players:3": player(3, 4) },
		);
		const again = entry(
			"again",
			[
				{
					store: "players",
					id: 2,
					type: "put",
					value: player(2, -1),
					paths: [["tid"]],
				},
			],
			{ "players:2": player(2, 4) },
		);
		const { out } = turnedDownMoves(
			[signing, trade, release, again],
			room(player(1, 9)),
		);
		// (He came in the trade that was only there because of the signing.)
		assert.deepEqual(ids(out), ["signing", "trade", "again"]);
	});

	test("a lineup set with him in it keeps everybody else's place", () => {
		const lineup = entry("lineup", [
			{
				store: "players",
				id: 1,
				type: "put",
				value: player(1, 4, { rosterOrder: 0 }),
				paths: [["rosterOrder"]],
			},
			{
				store: "players",
				id: 2,
				type: "put",
				value: player(2, 4, { rosterOrder: 1 }),
				paths: [["rosterOrder"]],
			},
		]);
		const { out, cut } = turnedDownMoves(
			[signs("signing", 1, 4), lineup],
			room(player(1, 9)),
		);
		assert.deepEqual(ids(out), ["signing"]);
		assert.isTrue(cut.has(lineup));
		assert.deepEqual(
			lineup.changeset.changes.map(({ id }) => id),
			[2],
		);
	});

	test("a pick traded away before it was used", () => {
		const drafts = entry(
			"drafts",
			[
				{
					store: "players",
					id: 1,
					type: "put",
					value: player(1, 4),
					paths: [["tid"]],
				},
				{ store: "draftPicks", id: 5, type: "delete" },
			],
			{ "players:1": player(1, -2), "draftPicks:5": { dpid: 5, tid: 4 } },
		);
		const { out } = turnedDownMoves(
			[drafts],
			new Map([["draftPicks:5", { dpid: 5, tid: 8 }]]),
		);
		assert.deepEqual(ids(out), ["drafts"]);
		assert.strictEqual(out[0]!.store, "draftPicks");
	});
});

test("inRoomAfter lays what a version changed on what the room had", () => {
	const had = player(1, -1);
	const put = (more: object): SyncChange =>
		({ store: "players", id: 1, type: "put", ...more }) as SyncChange;
	const from = { patch: undefined, advance: false };
	assert.strictEqual(
		inRoomAfter(had, { store: "players", id: 1, type: "delete" }, from),
		null,
	);
	// An edit that set his number, from a device that still had him elsewhere.
	assert.deepEqual(
		inRoomAfter(
			had,
			put({ value: player(1, 5, { value: 60 }), paths: [["value"]] }),
			from,
		),
		{ ...had, value: 60 } as any,
	);
	assert.strictEqual(
		inRoomAfter(had, put({ value: player(1, 5) }), from)!.tid,
		5,
	);
	assert.strictEqual(
		inRoomAfter(had, put({ value: undefined }), {
			patch: [[["tid"], 6]],
			advance: true,
		})!.tid,
		6,
	);
	assert.strictEqual(had.tid, -1);
});

test("the GM is told who has him now", () => {
	const name = (tid: number) => (tid === 9 ? "Owls" : undefined);
	const before = player(1, -1);
	const text = (now: any, store = "players") =>
		turnedDownText({ store, before, now }, name);
	assert.strictEqual(
		text(player(1, 9)),
		"The Owls got Player 1 first, so this didn't go through.",
	);
	assert.strictEqual(
		text(player(1, -1)),
		"Player 1 is a free agent now, so this didn't go through.",
	);
	assert.strictEqual(
		text(null),
		"Player 1 isn't available any more, so this didn't go through.",
	);
	assert.strictEqual(
		text({ dpid: 5, tid: 9 }, "draftPicks"),
		"One of the draft picks belongs to the Owls now, so this didn't go through.",
	);
});
