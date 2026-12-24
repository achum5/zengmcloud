import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import processTrade from "../trade/processTrade.ts";
import { setSyncEngine } from "./engineHolder.ts";
import {
	capDraftReadyForOnePick,
	entryStands,
	lastHoldoutToNotify,
	readyTakenBackByTrade,
	readyTeamTids,
	setDraftReady,
	setupDraftReady,
	shownPhaseReady,
	teardownDraftReady,
} from "./draftReady.ts";
import { nudgeId } from "./nudgeId.ts";
import type { DraftReadyEntry } from "./types.ts";

// "Unready if a trade is made" (Alex, 12-21): Dom was readied up through the
// draft with everyone else; had Alex traded the 9th pick to a CPU team, the
// room would have made that pick at once, with Dom wanting to trade for it.

type Ready = Record<string, DraftReadyEntry | null> | undefined;

describe("a ready that a trade takes back", () => {
	const key = "2026-5";
	const ready = (
		tid: number,
		untilPick: number,
		tradeMark?: string | null,
	): DraftReadyEntry => ({
		untilPick,
		draftKey: key,
		tid,
		...(tradeMark !== undefined ? { tradeMark } : {}),
	});

	test("stands until a person's trade, then not", () => {
		// Readied before any trade in the league: the mark is empty.
		assert.isTrue(entryStands(ready(0, 9, ""), ""));
		assert.isFalse(entryStands(ready(0, 9, ""), "trade1"));
		// Readied after that trade, before the next.
		assert.isTrue(entryStands(ready(0, 9, "trade1"), "trade1"));
		assert.isFalse(entryStands(ready(0, 9, "trade1"), "trade2"));
	});

	test("a ready that rides out trades, and one from before the box, stand", () => {
		assert.isTrue(entryStands(ready(0, 9, null), "trade2"));
		assert.isTrue(entryStands(ready(0, 9), "trade2"));
	});

	test("the room counts only the readies that still stand", () => {
		const room = {
			alex: ready(0, 30, ""),
			dom: ready(5, 30, ""),
			ben: ready(9, 30, null),
		};
		assert.deepEqual(readyTeamTids(room, [0, 5, 9], key, 9, ""), [0, 5, 9]);
		assert.deepEqual(readyTeamTids(room, [0, 5, 9], key, 9, "trade1"), [9]);
	});

	test("a ready a trade took back: that team is the holdout, told why", () => {
		// The 12-21 room: Cleveland readied to start free agency with the box ticked,
		// Charlotte then traded with a CPU team and readied again. Cleveland
		// is the one the room waits on, and its ready was the trade's doing.
		const room: Ready = {
			cle: ready(15, 1, "mark-before"),
			cha: ready(23, 1, null),
			bos: ready(0, 1, null),
		};
		const userTids = [0, 15, 23];
		const readyTids = readyTeamTids(room, userTids, key, 1, "mark-after");
		assert.deepEqual(readyTids, [0, 23]);
		// Charlotte's device - the one open, having just traded - may send it.
		assert.strictEqual(
			lastHoldoutToNotify({
				userTids,
				readyTids,
				onClockUser: false,
				myTid: 23,
			}),
			15,
		);
		assert.isTrue(readyTakenBackByTrade(room, 15, key, 1, "mark-after"));
		// Not a ready the trade took back: never readied, readied only for an
		// earlier step, or readied again since.
		assert.isFalse(readyTakenBackByTrade(room, 15, key, 1, "mark-before"));
		assert.isFalse(readyTakenBackByTrade(room, 15, key, 2, "mark-after"));
		assert.isFalse(readyTakenBackByTrade(room, 9, key, 1, "mark-after"));
		assert.isFalse(
			readyTakenBackByTrade(
				{ ...room, cle2: ready(15, 1, "mark-after") },
				15,
				key,
				1,
				"mark-after",
			),
		);
		// A new trade is a new stuck state, with its own push.
		assert.notStrictEqual(
			nudgeId("holdout", key, 1, 15, "mark-after"),
			nudgeId("holdout", key, 1, 15, "mark-before"),
		);
	});
});

// A draft of five teams, a pick each in round 1: R1P1..R1P5, all CPU teams
// but team 0's at pick 5. Team 3 is a league mate's.
const NUM_TEAMS = 5;
const draftPicks = [1, 2, 3, 4, 0].map((tid, i) => ({
	dpid: 100 + i,
	tid,
	originalTid: tid,
	round: 1,
	pick: i + 1,
	season: 2016,
}));

const stageKey = () => `${g.get("season")}-${PHASE.DRAFT}`;

const makeRoom = () => {
	const published: { entry: DraftReadyEntry | null; clearUids?: string[] }[] =
		[];
	let onChange: (ready: Ready) => void = () => {};
	return {
		published,
		deliver: (ready: Ready) => onChange(ready),
		transport: {
			subscribeDraftReady(cb: (ready: Ready) => void) {
				onChange = cb;
				return () => {};
			},
			async publishDraftReady(e: DraftReadyEntry | null, clearUids?: string[]) {
				published.push({ entry: e, clearUids });
			},
		},
	};
};

const pickSwap = (
	[tidA, dpidA]: [number, number],
	[tidB, dpidB]: [number, number],
) =>
	processTrade(
		[
			{
				tid: tidA,
				pids: [],
				pidsExcluded: [],
				dpids: [dpidA],
				dpidsExcluded: [],
			},
			{
				tid: tidB,
				pids: [],
				pidsExcluded: [],
				dpids: [dpidB],
				dpidsExcluded: [],
			},
		],
		undefined,
	);

describe("Unready if a trade is made, in a room", () => {
	beforeEach(async () => {
		vi.useFakeTimers();
		resetG();
		// Cache only. Another test file can leave a stub league behind, since
		// test files share a worker.
		(idb as any).league = undefined;
		g.setWithoutSavingToDB("numTeams", NUM_TEAMS);
		// (A copy: a trade changes the picks it moves.)
		await resetCache({ draftPicks: structuredClone(draftPicks) });
		g.setWithoutSavingToDB("phase", PHASE.DRAFT);
		g.setWithoutSavingToDB("numActiveTeams", NUM_TEAMS);
		g.setWithoutSavingToDB("userTids", [0, 3]);
		g.setWithoutSavingToDB("userTid", 0);
		local.leagueLoaded = true;
		// Never caught up, so nothing here tries to notify or advance.
		setSyncEngine({
			clientId: "me",
			localName: "Me",
			isCaughtUp: () => false,
			getAuthority: () => undefined,
		} as any);
	});

	afterEach(() => {
		teardownDraftReady();
		setSyncEngine(undefined as any);
		local.leagueLoaded = false;
		vi.useRealTimers();
	});

	test("the box goes up with the ready, and comes off with it", async () => {
		const room = makeRoom();
		setupDraftReady(room.transport as any);
		room.deliver({});

		await setDraftReady(5, true);
		assert.strictEqual(room.published.at(-1)?.entry?.tradeMark, "");

		// Written as null, never left out: a merge keeps a field a write omits.
		await setDraftReady(5, false);
		assert.strictEqual(room.published.at(-1)?.entry?.tradeMark, null);

		// After a trade, a new ready is from the league with it.
		g.setWithoutSavingToDB("userTradeMark", "trade1");
		await setDraftReady(5, true);
		assert.strictEqual(room.published.at(-1)?.entry?.tradeMark, "trade1");
	});

	test("Sim one pick keeps the team's choice", async () => {
		const room = makeRoom();
		setupDraftReady(room.transport as any);
		room.deliver({
			phone: { untilPick: 5, draftKey: stageKey(), tid: 0, tradeMark: "" },
		});

		await capDraftReadyForOnePick(undefined);
		const last = room.published.at(-1)?.entry;
		assert.strictEqual(last?.untilPick, 1);
		assert.strictEqual(last?.tradeMark, "");
	});

	test("a league mate's trade takes back the readies that asked, and only those", async () => {
		const room = makeRoom();
		setupDraftReady(room.transport as any);
		const entries: Ready = {
			me: { untilPick: 5, draftKey: stageKey(), tid: 0, tradeMark: "" },
			mate: { untilPick: 5, draftKey: stageKey(), tid: 3, tradeMark: null },
		};
		room.deliver(entries);
		await vi.advanceTimersByTimeAsync(0);
		assert.deepEqual(readyTeamTids(entries, [0, 3], stageKey(), 1), [0, 3]);
		assert.strictEqual(shownPhaseReady()?.ready, true);

		// CPU teams trading with each other: nothing to take back.
		await pickSwap([1, 100], [2, 101]);
		assert.strictEqual(g.get("userTradeMark"), "");
		assert.deepEqual(readyTeamTids(entries, [0, 3], stageKey(), 1), [0, 3]);

		// The league mate trades their pick to a CPU team.
		await pickSwap([3, 102], [4, 103]);
		assert.notStrictEqual(g.get("userTradeMark"), "");
		assert.deepEqual(readyTeamTids(entries, [0, 3], stageKey(), 1), [3]);

		// The header says so on the next look.
		room.deliver({ ...entries });
		await vi.advanceTimersByTimeAsync(0);
		assert.strictEqual(shownPhaseReady()?.ready, false);
		assert.strictEqual(shownPhaseReady()?.readyTeams, 1);
		// ...and why, in the list of who's ready.
		const teams = shownPhaseReady()?.teams ?? [];
		assert.strictEqual(teams.find((t) => t.tid === 0)?.takenBackByTrade, true);
		assert.isUndefined(teams.find((t) => t.tid === 3)?.takenBackByTrade);

		// Readying up again, from the league with the trade in it, stands.
		await setDraftReady(5, true);
		const again = room.published.at(-1)!.entry!;
		assert.deepEqual(
			readyTeamTids({ ...entries, me: again }, [0, 3], stageKey(), 1),
			[0, 3],
		);

		// And every trade a person's team makes is a new mark.
		const mark = g.get("userTradeMark");
		await pickSwap([0, 104], [1, 100]);
		assert.notStrictEqual(g.get("userTradeMark"), mark);
	});

	test("the trader's own open device tells the team whose ready it took back, once for the room", async () => {
		// 12-21: Charlotte traded at 1:27 AM and readied again from the same
		// phone; Cleveland's ready (box ticked) was taken back. The push went
		// to the one device picked by id - a closed phone - and waited seven
		// hours. Now the device that sees it sends it, under the state's id.
		g.setWithoutSavingToDB("userTid", 3);
		const sent: any[] = [];
		setSyncEngine({
			clientId: "mate",
			localName: "Mate",
			isCaughtUp: () => true,
			getAuthority: () => undefined,
			isRestoringAfterDiscard: () => false,
			publishNotification: async (n: any) => {
				sent.push(n);
				return true;
			},
		} as any);
		const room = makeRoom();
		setupDraftReady(room.transport as any);
		const entries: Ready = {
			dom: { untilPick: 5, draftKey: stageKey(), tid: 0, tradeMark: "" },
			mate: { untilPick: 5, draftKey: stageKey(), tid: 3, tradeMark: null },
		};
		room.deliver(entries);
		await vi.advanceTimersByTimeAsync(0);
		assert.lengthOf(sent, 0);

		await pickSwap([3, 102], [4, 103]);
		room.deliver({ ...entries });
		await vi.advanceTimersByTimeAsync(0);
		assert.lengthOf(sent, 1);
		assert.deepEqual(sent[0].targetTids, [0]);
		assert.match(sent[0].body, /^A trade took back your ready\. /);
		assert.strictEqual(
			sent[0].onceId,
			nudgeId("holdout", stageKey(), 1, 0, g.get("userTradeMark")),
		);

		// Asked again on every tick, sent once.
		room.deliver({ ...entries });
		await vi.advanceTimersByTimeAsync(2500);
		assert.lengthOf(sent, 1);
	});
});
