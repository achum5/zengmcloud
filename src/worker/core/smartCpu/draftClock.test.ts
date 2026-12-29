import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { draft } from "../index.ts";
import { afterPick } from "../realisticFrontOffice/draft.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import { classReadOf } from "../realisticFrontOffice/outlook.ts";
import { readTheClock } from "./draft.ts";
import { viewFor } from "./signing.ts";
import { SmartView } from "./worth.ts";

// The draft's picks as the smart CPU reads them: the pick on the clock as the
// prospect each team would take (readTheClock), the rest by the class board -
// and a team's values read again as the board changes with each pick.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
let tids: number[];

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createArenaLeague(9023);
	g.setWithoutSavingToDB("smartCpu", true);
	g.setWithoutSavingToDB("smartCpuDraftTrades", true);
	g.setWithoutSavingToDB("spectator", true);
	g.setWithoutSavingToDB("phase", PHASE.DRAFT);
	await draft.genOrder(false);
	tids = (await idb.cache.teams.getAll())
		.filter((t) => !t.disabled)
		.map((t) => t.tid);
}, 300_000);

afterAll(() => {
	Math.random = realRandom;
});

const orderNow = async () =>
	(
		await idb.cache.draftPicks.indexGetAll(
			"draftPicksBySeason",
			g.get("season"),
		)
	)
		.filter((dp) => dp.pick > 0)
		.sort((a, b) => a.round - b.round || a.pick - b.pick);

// Every team's value of what it holds, by this view and by one made afresh.
const staleness = async (view: SmartView) => {
	await view.prime();
	const fresh = new SmartView(view.outlook, view.humans);
	await fresh.prime();
	const off: string[] = [];
	for (const tid of tids) {
		const a = view.value(tid, view.heldNow(tid));
		const b = fresh.value(tid, fresh.heldNow(tid));
		if (Math.abs(a - b) > 1e-9) {
			off.push(`team ${tid}: ${a} kept, ${b} afresh`);
		}
	}
	return off;
};

test(
	"on the clock, each team reads the pick as the prospect it would take; the other picks by the board",
	{ timeout: 600_000 },
	async () => {
		const outlook = await currentOutlook();
		const board = outlook.classBoard!;
		assert.isDefined(board);
		const [first, second] = await orderNow();
		const view = viewFor(outlook);
		await view.prime();
		const choices = readTheClock(view, first!, tids)!;
		try {
			assert.strictEqual(choices.size, tids.length);
			for (const tid of tids) {
				assert.strictEqual(classReadOf(outlook, first!, tid), choices.get(tid));
				assert.strictEqual(
					classReadOf(outlook, second!, tid),
					board.prospects[1],
				);
			}
			// Read without a team, it is the board's.
			assert.strictEqual(classReadOf(outlook, first!), board.prospects[0]);
			// A view's values follow the read: the same as one made afresh.
			assert.deepStrictEqual(await staleness(view), []);
		} finally {
			board.clock = undefined;
		}
		assert.deepStrictEqual(await staleness(view), []);
	},
);

test(
	"after a pick, a team's values read its picks off the new board",
	{ timeout: 600_000 },
	async () => {
		const outlook = await currentOutlook();
		const view = viewFor(outlook);
		await view.prime();
		for (const tid of tids) {
			view.value(tid, view.heldNow(tid));
		}
		// A reach: the board's sixth man taken first moves the read of the
		// next five picks.
		const [first, second] = await orderNow();
		const secondWas = view.pickFloorNow(second!);
		const taken = outlook.classBoard!.prospects[5]!;
		await draft.selectPlayer(first!, taken.pid);
		await afterPick();
		assert.notInclude(
			outlook.classBoard!.prospects.map((p) => p.pid),
			taken.pid,
		);
		assert.deepStrictEqual(await staleness(view), []);
		// The first pick left is now good for the best prospect left, who is
		// the same as before: worth more than as the second pick.
		const after = viewFor(await currentOutlook());
		await after.prime();
		assert.isAbove(after.pickFloorNow(second!), secondWas);
	},
);
