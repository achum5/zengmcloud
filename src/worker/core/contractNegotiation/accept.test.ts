import { afterEach, assert, beforeAll, test } from "vitest";
import { contractNegotiation } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { beforeTests, givePlayerMinContract } from "./testHelpers.ts";
import { generateContractOptions } from "./generateContractOptions.ts";
import { getContractStartSeason } from "../../util/getContractStartSeason.ts";

beforeAll(beforeTests);
afterEach(() => idb.cache.negotiations.clear());

test("no signing non-minimum contracts that cause team to exceed the salary cap", async () => {
	const pid = 1;
	await givePlayerMinContract(pid);
	const negotiation = await contractNegotiation.create(pid, false);
	if (typeof negotiation === "string") {
		throw new Error("Should never happen");
	}
	const error2 = await contractNegotiation.accept({
		negotiation,
		amount: g.get("salaryCap"),
		exp: g.get("season") + 1,
		dryRun: false,
	});
	assert.strictEqual(
		error2,
		"You cannot go over the salary cap to sign free agents to contracts higher than the minimum salary.",
	);
});

test("with resignAskedLengthOnly, a re-signing is only for the years he asks for", async () => {
	const pid = 1;
	await givePlayerMinContract(pid);
	const p = await idb.cache.players.get(pid);
	if (!p?.contractDemand) {
		throw new Error("Should never happen");
	}
	const startSeason = getContractStartSeason();
	const asked = startSeason + 2;
	p.contractDemand.exp = asked;
	await idb.cache.players.put(p);

	const tid = g.get("userTid");
	const resigning = { pid, tid, resigning: true };
	const freeAgent = { pid, tid, resigning: false };
	const signable = (negotiation: typeof resigning, exp: number) =>
		contractNegotiation.accept({
			negotiation,
			amount: g.get("minContract"),
			exp,
			dryRun: true,
		});
	const lengths = async (negotiation: typeof resigning) =>
		(
			await generateContractOptions(
				negotiation,
				{ amount: g.get("minContract") / 1000, exp: asked },
				50,
			)
		).map((row) => row.years);

	g.setWithoutSavingToDB("resignAskedLengthOnly", true);
	try {
		assert.strictEqual(await signable(resigning, asked), undefined);
		assert.strictEqual(
			await signable(resigning, asked + 1),
			"In this league, players can only re-sign for the number of years they ask for.",
		);
		assert.deepStrictEqual(await lengths(resigning), [3]);

		// Free agents still sign for any length.
		assert.strictEqual(await signable(freeAgent, asked + 1), undefined);
		assert.deepStrictEqual(await lengths(freeAgent), [1, 2, 3, 4, 5]);
	} finally {
		g.setWithoutSavingToDB("resignAskedLengthOnly", false);
	}

	// Off, a re-signing is for any length too.
	assert.strictEqual(await signable(resigning, asked + 1), undefined);
	assert.deepStrictEqual(await lengths(resigning), [1, 2, 3, 4, 5]);
});
