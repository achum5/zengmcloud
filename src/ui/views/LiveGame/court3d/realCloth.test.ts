import { assert, beforeAll, describe, test } from "vitest";
import type { Look, Outfit } from "./figure.ts";
import { loadMesh, wearOf } from "./meshBody.ts";
import { pressWear } from "./pressDress.ts";
import { inTeamCloth } from "./realCloth.ts";

const kit = {
	jersey: "#112233",
	trim: "#112233",
	number: "#112233",
	numberEdge: "#112233",
	shorts: "#445566",
	stripe: "#445566",
	sock: "#445566",
	shoe: "#111111",
	sole: "#eeeeee",
};
const look = (outfit?: Outfit, more: Partial<Look> = {}) =>
	({
		skin: "#8d5524",
		kit,
		jerseyNumber: "",
		lastName: "",
		...more,
		outfit,
	}) as Look;

beforeAll(async () => {
	await loadMesh();
});

describe("clothes made as cloth", () => {
	test("everything a scene paints on somebody is hung on him instead", () => {
		for (const outfit of [
			{ sleeves: "short", plain: true },
			{ sleeves: "long", plain: true },
			{ sleeves: "short", plain: true, trousers: true },
			{ sleeves: "long", plain: true, trousers: true },
			{ sleeves: "long", trousers: true },
			{ sleeves: "long", shirt: "#ffffff", trousers: true },
			{ sleeves: "long", shirt: "#ffffff", tie: "#aa0000", trousers: true },
		] as Outfit[]) {
			for (const street of [undefined, true] as const) {
				const worn = look(outfit, street ? { street } : {});
				assert.strictEqual(wearOf(worn), 0);
				assert.notStrictEqual(wearOf(inTeamCloth(worn)), 0);
			}
		}
	});

	test("his uniform, his bare chest and what is cloth already are left as they are", () => {
		for (const outfit of [
			undefined,
			{ bare: true },
			{ sleeves: "long", plain: true, over: { top: "shooter" } },
			{ sleeves: "long", trousers: true, cloth: "quarterZip" },
		] as (Outfit | undefined)[]) {
			const worn = look(outfit);
			assert.strictEqual(inTeamCloth(worn), worn);
		}
	});

	test("the team's gear keeps its logo, a man's own clothes have none", () => {
		const tee: Outfit = { sleeves: "short", plain: true };
		assert.strictEqual(
			inTeamCloth(look(tee, { wordmark: "Hawks" })).outfit!.street!.topStyle,
			"printed",
		);
		assert.isUndefined(inTeamCloth(look(tee)).outfit!.street!.topStyle);
	});

	test("a suit worn as street clothes is cloth too", () => {
		const suits = Array.from({ length: 40 }, (_, pid) =>
			pressWear(pid, 1, look()),
		).filter((l) => l.outfit?.cloth === "suit");
		assert.isAbove(suits.length, 0);
		for (const l of suits) {
			assert.notStrictEqual(wearOf(l), 0);
		}
	});
});
