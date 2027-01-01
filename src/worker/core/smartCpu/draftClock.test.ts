import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import type { DraftPick, Player } from "../../../common/types.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { draft } from "../index.ts";
import { afterPick } from "../realisticFrontOffice/draft.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import { classReadOf, classReadsOf } from "../realisticFrontOffice/outlook.ts";
import { DIRECTION_SLACK, smartGuardOffer } from "./humanTrades.ts";
import {
	dealsNow,
	marketSettings,
	smartTraceWatchers,
	type MarketTrace,
} from "./market.ts";
import { viewFor } from "./signing.ts";
import { SmartView } from "./worth.ts";

// The draft's picks as the smart CPU reads them: the pick on the clock as the
// prospect each team would take, the rest as the one it wants most of those the
// class board leaves for them - and a team's values read again as the board
// changes with each pick. And draft night's market of them.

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
	// Every pick on the same pay: a bigger salary is a reason to turn down an
	// earlier one, for a team it leaves with less cap room.
	g.setWithoutSavingToDB("draftPickAutoContractPercent", 0);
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
	"on the clock, each team reads the pick as the prospect it would take; the other picks as whom it wants most of those left",
	{ timeout: 600_000 },
	async () => {
		const outlook = await currentOutlook();
		const board = outlook.classBoard!;
		assert.isDefined(board);
		const [first, second] = await orderNow();
		const view = viewFor(outlook);
		await view.prime();
		const mostWanted = (tid: number, left: typeof board.prospects) =>
			Math.max(...left.map((p) => board.wants!(tid, p)!));
		for (const tid of tids) {
			// Anybody who would be drafted, for the pick on the clock.
			const choice = classReadOf(outlook, first!, tid)!;
			const all = board.prospects.slice(0, board.order.length);
			assert.include(all, choice);
			assert.strictEqual(board.wants!(tid, choice), mostWanted(tid, all));
			const left = all.slice(1);
			const read = classReadOf(outlook, second!, tid)!;
			assert.include(left, read);
			assert.strictEqual(board.wants!(tid, read), mostWanted(tid, left));
			// Both of them the team's: nobody twice.
			const both = classReadsOf(outlook, [second!, first!], tid);
			assert.strictEqual(both[1], choice);
			assert.notStrictEqual(both[0], both[1]);
		}
		// Read without a team, it is the board's.
		assert.strictEqual(classReadOf(outlook, first!), board.prospects[0]);
		assert.strictEqual(classReadOf(outlook, second!), board.prospects[1]);
		// A view's values follow the read: the same as one made afresh.
		assert.deepStrictEqual(await staleness(view), []);
	},
);

// Every team read the pick on the clock as the prospect its owner did, and its
// owner asked more for what was still to come of it than anybody counted it at:
// no pick of the owner's 2028 draft found a team that wanted it (2026-12-31).
test(
	"on draft night the draft's own pieces find bidders, and nothing else is for sale",
	{ timeout: 600_000 },
	async () => {
		const shopped: { x: Player | DraftPick; buyers: number }[] = [];
		const watch = (t: MarketTrace) => {
			if (t.stage === "shopped") {
				shopped.push({ x: t.x, buyers: t.buyers!.length });
			}
		};
		smartTraceWatchers.push(watch);
		const view = viewFor(await currentOutlook());
		try {
			await view.prime();
			const cpu = new Set(tids);
			for (const d of await dealsNow(view, cpu)) {
				assert.isAbove(d.sellerGain, marketSettings.minGain);
				assert.include([...d.out.players, ...d.out.picks], d.x);
			}
		} finally {
			smartTraceWatchers.splice(smartTraceWatchers.indexOf(watch), 1);
			view.realPrices = undefined;
		}
		assert.isAbove(shopped.length, 0);
		assert.isTrue(shopped.some((s) => s.buyers > 0));
		for (const { x } of shopped) {
			assert.isFalse("pid" in x);
			assert.isAbove((x as DraftPick).pick, 0);
		}
	},
);

// The owner's league, 2028 draft: Miami turned down the 5th pick for its 6th,
// and Denver for its 7th - a first they gave counted for more than a first they
// got, and a pick was read as the one prospect the board had going there.
test(
	"no team turns down a better pick of the draft for its own",
	{ timeout: 600_000 },
	async () => {
		const outlook = await currentOutlook();
		const view = viewFor(outlook);
		await view.prime();
		const firsts = (await orderNow()).filter((dp) => dp.round === 1);
		for (const [k, own] of firsts.entries()) {
			for (const better of [1, 2, 6].map((up) => firsts[k - up])) {
				if (!better || better.tid === own.tid) {
					continue;
				}
				const out = { pids: [], dpids: [own.dpid] };
				const inn = { pids: [], dpids: [better.dpid] };
				const answer = await smartGuardOffer(own.tid, better.tid, out, inn);
				// But not to a rival, and two picks good for the same player are
				// priced alike only to within the model's noise.
				assert.isTrue(
					answer.ok ||
						answer.reason === "rival" ||
						(answer.reason === "value" && answer.worth! > -DIRECTION_SLACK),
					`${better.pick} for ${own.pick}: ${JSON.stringify(answer)}`,
				);
			}
		}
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
