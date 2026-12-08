import { afterEach, assert, beforeEach, test } from "vitest";
import { homeState } from "../../../common/college.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { giveHomeStates } from "./homeStates.ts";

// A US-born recruit's home state goes by where D1 players are from; born
// abroad, real, or a relative's son or brother, his own stays.

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(11);
});
afterEach(() => {
	Math.random = realRandom;
});

const kid = (loc: string, extra: Partial<PlayerWithoutKey> = {}) =>
	({
		born: { year: 2008, loc },
		real: undefined,
		relatives: [],
		...extra,
	}) as unknown as PlayerWithoutKey;

test("spread like D1 players': Texas and California the most", () => {
	const counts = new Map<string, number>();
	const kids = Array.from({ length: 3000 }, () => kid("Vermont, USA"));
	giveHomeStates(kids);
	for (const p of kids) {
		const st = homeState(p.born.loc)!;
		assert.match(p.born.loc, /, USA$/);
		counts.set(st, (counts.get(st) ?? 0) + 1);
	}
	assert((counts.get("TX") ?? 0) > (counts.get("VT") ?? 0) * 20);
	assert((counts.get("CA") ?? 0) > (counts.get("WY") ?? 0) * 20);
});

test("born abroad, real, or a relative's: his own", () => {
	const abroad = kid("France");
	const real = kid("Ohio, USA", { real: true });
	const son = kid("Ohio, USA", {
		relatives: [{ type: "father", pid: 1, name: "A B" }],
	});
	giveHomeStates([abroad, real, son]);
	assert.strictEqual(abroad.born.loc, "France");
	assert.strictEqual(real.born.loc, "Ohio, USA");
	assert.strictEqual(son.born.loc, "Ohio, USA");
});
