import { afterEach, assert, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { setSyncEngine } from "../sync/engineHolder.ts";

// Coarse Ratings with "Your team exempt": this device's own team (userTid) is
// shown exact, everyone else on the tens digit - with "only while connected",
// only while the league is in its cloud room (the sync engine is up). What's
// written for the whole league (sharedWithLeague) never gets the exemption.

const OWN = 4;
const OTHER = 5;

const shown = async ({
	cloudOnly = false,
	connected = false,
	userTeamToo = false,
	sharedWithLeague = false,
}: {
	cloudOnly?: boolean;
	connected?: boolean;
	userTeamToo?: boolean;
	sharedWithLeague?: boolean;
} = {}) => {
	resetG();
	g.setWithoutSavingToDB("season", 2010);
	g.setWithoutSavingToDB("userTid", OWN);
	g.setWithoutSavingToDB("userTids", [OWN, OTHER]);
	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	g.setWithoutSavingToDB("hideRatingsOnesDigitExceptUserTeam", true);
	g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamCloudOnly", cloudOnly);
	g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamToo", userTeamToo);
	setSyncEngine(connected ? ({} as any) : undefined);

	const players = [OWN, OTHER].map((tid, pid) => {
		const p: any = {
			pid,
			...player.generate(tid, 25, 2006, false, DEFAULT_LEVEL),
		};
		p.tid = tid;
		p.ratings = [{ ...p.ratings[0], season: 2010, ovr: 56, pot: 63 }];
		return p;
	});
	await resetCache({ players });
	const out = await player.formatAll(await idb.cache.players.getAll(), {
		attrs: ["pid", "tid"],
		ratings: ["ovr", "pot"],
		season: 2010,
		showNoStats: true,
		sharedWithLeague,
	});
	const byTid = new Map(out.map((p: any) => [p.tid, p.ratings.ovr]));
	return { own: byTid.get(OWN), other: byTid.get(OTHER) };
};

afterEach(() => {
	setSyncEngine(undefined);
});

describe("Coarse Ratings, your team exempt", () => {
	test("your team exact, everyone else's tens digit", async () => {
		assert.deepStrictEqual(await shown(), { own: 56, other: 5 });
	});

	test("only one team: the one this device plays as", async () => {
		// (userTids holds a league mate's team too.)
		const { other } = await shown();
		assert.strictEqual(other, 5);
	});

	test("only while connected: tens digit in a clone or offline", async () => {
		assert.deepStrictEqual(await shown({ cloudOnly: true }), {
			own: 5,
			other: 5,
		});
		assert.deepStrictEqual(await shown({ cloudOnly: true, connected: true }), {
			own: 56,
			other: 5,
		});
	});

	test("put back on the tens digit for a screenshot", async () => {
		assert.deepStrictEqual(
			await shown({ cloudOnly: true, connected: true, userTeamToo: true }),
			{ own: 5, other: 5 },
		);
	});

	test("written for the whole league: the league's rule alone", async () => {
		assert.deepStrictEqual(
			await shown({ connected: true, sharedWithLeague: true }),
			{ own: 5, other: 5 },
		);
	});
});

// Once a rating is revealed it stays revealed: a player who was on this
// device's team keeps his exact ratings for every season up to the last one he
// spent there - his years elsewhere before he came too - and the seasons since
// he left go back to the tens digit.
describe("Coarse Ratings, a player who left your team", () => {
	const history = async ({
		cloudOnly = false,
		connected = false,
		sharedWithLeague = false,
	}: {
		cloudOnly?: boolean;
		connected?: boolean;
		sharedWithLeague?: boolean;
	} = {}) => {
		resetG();
		g.setWithoutSavingToDB("season", 2010);
		g.setWithoutSavingToDB("userTid", OWN);
		g.setWithoutSavingToDB("userTids", [OWN, OTHER]);
		g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
		g.setWithoutSavingToDB("hideRatingsOnesDigitExceptUserTeam", true);
		g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamCloudOnly", cloudOnly);
		g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamToo", false);
		setSyncEngine(connected ? ({} as any) : undefined);

		const p: any = {
			pid: 0,
			...player.generate(OTHER, 25, 2005, false, DEFAULT_LEVEL),
		};
		p.tid = OTHER;
		const row = p.ratings[0];
		p.ratings = [2007, 2008, 2009, 2010].map((season, i) => ({
			...row,
			season,
			ovr: 52 + i,
			pot: 60 + i,
		}));
		// Elsewhere in 2007, here for 2008 and 2009, gone after.
		p.stats = [
			[2007, OTHER],
			[2008, OWN],
			[2009, OWN],
			[2010, OTHER],
		].map(([season, tid]) => ({
			season,
			tid,
			playoffs: false,
		}));
		p.transactions = [];
		await resetCache({ players: [p] });
		const out: any = await player.format((await idb.cache.players.get(0))!, {
			attrs: ["pid", "tid", "revealedThrough"],
			ratings: ["season", "ovr"],
			showNoStats: true,
			sharedWithLeague,
		});
		return {
			through: out.revealedThrough,
			ovrs: out.ratings.map((r: any) => r.ovr),
		};
	};

	test("his seasons through his last one here stay exact", async () => {
		assert.deepStrictEqual(await history(), {
			through: 2009,
			ovrs: [52, 53, 54, 5],
		});
	});

	test("only while connected: nothing stays exact in a clone or offline", async () => {
		assert.deepStrictEqual(await history({ cloudOnly: true }), {
			through: undefined,
			ovrs: [5, 5, 5, 5],
		});
		assert.deepStrictEqual(
			await history({ cloudOnly: true, connected: true }),
			{ through: 2009, ovrs: [52, 53, 54, 5] },
		);
	});

	test("written for the whole league: the league's rule alone", async () => {
		assert.deepStrictEqual(await history({ sharedWithLeague: true }), {
			through: undefined,
			ovrs: [5, 5, 5, 5],
		});
	});
});
