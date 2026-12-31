import {
	afterAll,
	assert,
	beforeAll,
	beforeEach,
	describe,
	test,
	vi,
} from "vitest";
import { repairAwardLabels } from "./repairAwardLabels.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import type { AwardSettings } from "../../../common/types.ts";
import { relabelAwardsFromSettings } from "../../../common/awards.ts";

// A league database small enough to read at a glance, and real enough for the
// sweep: it walks every awards row and every player. (What it changes goes
// through the cache: `row` is the league's as it is now.)
const fakeLeague = (data: { awards: any[]; players: any[] }) => {
	const stores: Record<string, Map<any, any>> = {
		awards: new Map(data.awards.map((row) => [row.season, row])),
		players: new Map(data.players.map((p) => [p.pid, p])),
	};
	const cached = async (store: string) =>
		(await (idb.cache as any)[store].getAllByKey()) as Record<string, any>;

	return {
		stores,
		row: async (store: string, key: number) =>
			(await cached(store))[key] ?? stores[store]!.get(key),
		all: async (store: string) => {
			const inCache = await cached(store);
			return [...stores[store]!].map(([key, row]) => inCache[key] ?? row);
		},
		// The cache as it is saved.
		save: async () => {
			for (const store of Object.keys(stores)) {
				for (const row of Object.values(await cached(store))) {
					stores[store]!.set(store === "awards" ? row.season : row.pid, row);
				}
			}
		},
		league: {
			getAll: async (store: string) => [...stores[store]!.values()],
			getAllKeys: async (store: string) => [...stores[store]!.keys()],
			transaction: (store: string) => ({
				store: { get: async (key: any) => stores[store]!.get(key) },
			}),
		} as any,
	};
};

// How many rows were changed.
const countPuts = () => {
	const puts = [
		vi.spyOn(idb.cache.awards, "put"),
		vi.spyOn(idb.cache.players, "put"),
	];
	return () => puts.reduce((sum, put) => sum + put.mock.calls.length, 0);
};

const allLeague: AwardSettings[number] = {
	shortName: "ALL",
	name: "All-League",
	formula: "ewa / 22",
	showStats: "offense",
	numTeams: 3,
};

const allDefensive: AwardSettings[number] = {
	shortName: "DEF",
	name: "All-Defensive",
	formula: "ewa / 22",
	showStats: "defense",
	numTeams: 2,
};

const awardsRow = (season: number, name: string) => ({
	season,
	bestRecord: 0,
	bestRecordConfs: {},
	bestRecordDivs: {},
	awards: [
		{
			...allLeague,
			name,
			winner: [[{ pid: 1, tid: 3 }], [{ pid: 2, tid: 4 }], []],
		},
	],
});

// A player's own copy of a team award carries numTeams, which is what keeps an
// abbrev handed from a team award to an individual one from relabeling it.
const playerAward = (season: number, name: string) => ({
	season,
	name,
	shortName: "ALL",
	index: 0,
	rank: 1,
	numTeams: 3,
});

const player = (pid: number, seasons: number[], name: string) => ({
	pid,
	awards: seasons.map((season) => playerAward(season, name)),
});

// Every test here swaps in a fake database. Test files share one worker, so
// put the real one back when done or the next file reads from the fake.
let realLeague: typeof idb.league;
beforeAll(() => {
	realLeague = idb.league;
});
afterAll(() => {
	idb.league = realLeague;
});

describe("repairAwardLabels", () => {
	beforeEach(async () => {
		resetG();
		await resetCache();
	});

	// The case that has no diff behind it: the settings already say All-NBA and
	// every season still says All-League.
	test("a rename made before any of this existed still lands", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-League"), awardsRow(2006, "All-League")],
			players: [
				player(1, [2005, 2006], "All-League"),
				player(2, [2005, 2006], "All-League"),
			],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		const result = await repairAwardLabels();
		assert.strictEqual(result?.seasons, 2);
		assert.strictEqual(result?.players, 2);

		for (const row of await db.all("awards")) {
			assert.strictEqual(row.awards[0].name, "All-NBA");
			// The abbrev identifies the award and never moves.
			assert.strictEqual(row.awards[0].shortName, "ALL");
		}
		for (const p of await db.all("players")) {
			for (const award of p.awards) {
				assert.strictEqual(award.name, "All-NBA");
				assert.strictEqual(award.shortName, "ALL");
			}
		}
	});

	test("running it again does nothing", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-League")],
			players: [
				player(1, [2005], "All-League"),
				player(2, [2005], "All-League"),
			],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		await repairAwardLabels();
		const puts = countPuts();
		await repairAwardLabels();
		assert.strictEqual(puts(), 0);
	});

	test("a league that was never renamed is not touched at all", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-League")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [allLeague]);

		const puts = countPuts();
		await repairAwardLabels();
		assert.strictEqual(puts(), 0);
	});

	// A player's own copy can be stale on its own - an interrupted sweep, a
	// season synced from a device that had already relabeled its row.
	test("a stale player copy is repaired even when the season is already right", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-NBA")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		// The row itself agrees, so nothing there says a repair is needed - but
		// the check reads the rows, so this only happens alongside a season that
		// IS stale.
		db.stores.awards!.set(2006, awardsRow(2006, "All-League"));
		db.stores.players!.get(1)!.awards.push(playerAward(2006, "All-League"));

		await repairAwardLabels();
		for (const award of (await db.row("players", 1)).awards) {
			assert.strictEqual(award.name, "All-NBA");
		}
	});

	// An abbrev the settings no longer use, with the award that took its slot
	// still here under its own name: this one was deleted, and a deleted award
	// keeps the history it earned.
	test("a deleted award keeps its own history", async () => {
		const db = fakeLeague({
			awards: [
				{
					...awardsRow(2005, "All-League"),
					awards: [
						awardsRow(2005, "All-League").awards[0],
						{
							...allDefensive,
							winner: [[{ pid: 1, tid: 3 }], []],
						},
					],
				},
			],
			players: [
				{
					pid: 1,
					awards: [
						playerAward(2005, "All-League"),
						{
							...playerAward(2005, "All-Defensive"),
							shortName: "DEF",
							index: 1,
						},
					],
				},
			],
		});
		idb.league = db.league;
		// All-League is gone; All-Defensive has shifted up into its slot.
		g.setWithoutSavingToDB("awards", [allDefensive]);

		const puts = countPuts();
		await repairAwardLabels();
		assert.strictEqual(puts(), 0);
		assert.strictEqual(
			(await db.row("awards", 2005)).awards[0].name,
			"All-League",
		);
	});

	// The same shape, but nothing else is claiming the slot and the new abbrev
	// is nowhere in the history: this award was renamed, abbrev and all, before
	// any of this existed.
	test("a rename that changed the abbrev too still lands", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-League")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [
			{ ...allLeague, name: "All-NBA", shortName: "ANBA" },
		]);

		const result = await repairAwardLabels();
		assert.strictEqual(result?.seasons, 1);
		assert.strictEqual(result?.players, 1);

		const award = (await db.row("awards", 2005)).awards[0];
		assert.strictEqual(award.name, "All-NBA");
		assert.strictEqual(award.shortName, "ANBA");
		const own = (await db.row("players", 1)).awards[0];
		assert.strictEqual(own.name, "All-NBA");
		assert.strictEqual(own.shortName, "ANBA");
	});

	// An individual award is not the same award as a team one, whatever slot it
	// lands in.
	test("a slot that changed kind is left alone", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-League")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [
			{
				shortName: "MVP",
				name: "Most Valuable Player",
				formula: "ewa",
				showStats: "overall",
			} as any,
		]);

		const puts = countPuts();
		await repairAwardLabels();
		assert.strictEqual(puts(), 0);
	});
});

// A COPY THAT NO SEASON GIVES AWAY.
//
// Detection reads the awards rows. A player whose own copy is stale while
// every season already agrees is invisible to that - so the players in memory
// are checked too, and everybody else is relabeled as he is read (see
// relabelAwardsFromSettings), which is what a page actually shows.
describe("a stale player copy with no stale season", () => {
	beforeEach(async () => {
		resetG();
		await resetCache();
	});

	test("a player in memory is enough to trigger the sweep", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-NBA")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		// The same man, sitting in the cache the way an active player does.
		await idb.cache.players.add(player(1, [2005], "All-League") as any);
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		await repairAwardLabels();

		assert.strictEqual(
			(await db.row("players", 1)).awards[0].name,
			"All-NBA",
			"the stored copy",
		);
	});

	// A LEAGUE THAT HAS NO AWARDS ROWS AT ALL.
	//
	// Started from real rosters, its players carry decades of awards and the
	// awards store is empty. A sweep that looked for winners in the seasons
	// found nothing to look at and repaired nothing - on every league load,
	// forever, because the staleness it kept detecting was never fixed.
	test("the players are swept even with no season to name them", async () => {
		const db = fakeLeague({
			awards: [],
			players: [
				player(1, [1970, 1971], "All-League"),
				player(2, [1985], "All-League"),
			],
		});
		idb.league = db.league;
		await idb.cache.players.add(player(1, [1970], "All-League") as any);
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		const result = await repairAwardLabels();

		assert.strictEqual(result!.players, 2, "players relabeled");
		for (const pid of [1, 2]) {
			for (const award of (await db.row("players", pid)).awards) {
				assert.strictEqual(award.name, "All-NBA", `player ${pid}`);
			}
		}

		// And having been fixed, it stays fixed: the next load finds nothing.
		await db.save();
		await resetCache();
		await idb.cache.players.add(db.stores.players!.get(1) as any);
		const puts = countPuts();
		await repairAwardLabels();
		assert.strictEqual(puts(), 0, "a second load writes");
	});

	test("nobody in memory, so the stored copy waits for a read", async () => {
		const db = fakeLeague({
			awards: [awardsRow(2005, "All-NBA")],
			players: [player(1, [2005], "All-League")],
		});
		idb.league = db.league;
		g.setWithoutSavingToDB("awards", [{ ...allLeague, name: "All-NBA" }]);

		await repairAwardLabels();

		// Nothing detectable, so nothing written - and nothing needs to be,
		// because this is what every page will show him as.
		assert.strictEqual(
			relabelAwardsFromSettings((await db.row("players", 1)).awards, [
				{ ...allLeague, name: "All-NBA" },
			])![0]!.name,
			"All-NBA",
		);
	});
});
