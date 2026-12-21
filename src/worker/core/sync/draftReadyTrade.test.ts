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
	readyTeamTids,
	setDraftReady,
	setupDraftReady,
	shownPhaseReady,
	teardownDraftReady,
} from "./draftReady.ts";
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

	test("a ready a trade took back can't send the last-holdout nudge", () => {
		const base = {
			latestReady: { uidA: ready(0, 9, ""), uidB: ready(5, 9, null) },
			userTids: [0, 5, 9],
			readyTids: [0, 5],
			stageKey: key,
			nextStep: 9,
			onClockUser: false,
			clientId: "uidA",
		};
		assert.strictEqual(lastHoldoutToNotify({ ...base, tradeMark: "" }), 9);
		assert.strictEqual(
			lastHoldoutToNotify({ ...base, tradeMark: "trade1" }),
			undefined,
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
		await resetCache({ draftPicks });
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
});
