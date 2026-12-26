import { assert, describe, test } from "vitest";
import { adOf, adOn, adPlanFor, ADS_SHOWN, adsFor } from "./arenaAds.ts";
import {
	arenaAdPictureIds,
	withArenaAdPictures,
} from "../../../../common/arenaAdPictures.ts";

describe("the building's sponsors", () => {
	test("made up for a building, the same every game in it, none twice", () => {
		const a = adsFor("BOS", ["#007a33", "#ffffff", "#000000"], undefined);
		const b = adsFor("BOS", ["#007a33", "#ffffff", "#000000"], undefined);
		assert.strictEqual(a.length, ADS_SHOWN);
		assert.deepEqual(
			a.map((x) => x.text),
			b.map((x) => x.text),
		);
		assert.strictEqual(new Set(a.map((x) => x.text)).size, ADS_SHOWN);
	});

	test("the team's own first, in its colors where it gave none", () => {
		const ads = adsFor(
			"BOS",
			["#007a33", "#ffffff", "#000000"],
			[
				{ text: "Super Mart", sub: "groceries" },
				{},
				{ text: "Acme", bg: "#112233", fg: "#ffcc00" },
			],
		);
		assert.strictEqual(ads.length, ADS_SHOWN);
		assert.strictEqual(ads[0]!.text, "SUPER MART");
		assert.strictEqual(ads[0]!.sub, "GROCERIES");
		assert.strictEqual(ads[0]!.bg, "#007a33");
		assert.strictEqual(ads[0]!.fg, "#ffffff");
		// (The blank one skipped.)
		assert.strictEqual(ads[1]!.text, "ACME");
		assert.strictEqual(ads[1]!.bg, "#112233");
		assert.strictEqual(ads[1]!.fg, "#ffcc00");
	});

	test("an ad's uploaded picture is kept with the court and filled in for the game", () => {
		const court = {
			arenaAds: [
				{ text: "A", imageURL: "pic:0123456789abcdef0123" },
				{ text: "B", imageURL: "https://example.com/b.png" },
				{ text: "C", imageURL: "pic:ffffffffffffffffffff" },
			],
		};
		assert.deepEqual(arenaAdPictureIds(court), [
			"0123456789abcdef0123",
			"ffffffffffffffffffff",
		]);
		const filled = withArenaAdPictures(court.arenaAds, {
			"0123456789abcdef0123": "data:image/png;base64,AAAA",
		});
		assert.strictEqual(filled[0]!.imageURL, "data:image/png;base64,AAAA");
		assert.strictEqual(filled[1]!.imageURL, "https://example.com/b.png");
		// (Gone from the league: no picture, the words.)
		assert.isUndefined(filled[2]!.imageURL);
		assert.strictEqual(filled[2]!.text, "C");
	});
});

describe("which board has which sponsor, and when", () => {
	const names = (
		plan: ReturnType<typeof adPlanFor>,
		board: "table" | "basket",
	) => plan.turns[board].map((i) => (i === "name" ? i : plan.ads[i]!.text));
	const COLORS: [string, string, string] = ["#007a33", "#ffffff", "#000000"];

	test("made up: every board the same, and the team's own screen once round", () => {
		const plan = adPlanFor("BOS", COLORS, undefined);
		assert.strictEqual(plan.ads.length, ADS_SHOWN);
		assert.deepEqual(plan.turns.table, [0, 1, 2, 3, "name"]);
		for (let turn = 0; turn < 20; turn++) {
			assert.strictEqual(adOn(plan, "table", turn), adOn(plan, "basket", turn));
		}
		assert.isUndefined(plan.arm);
		assert.isUndefined(plan.pad);
	});

	test("a real building's: all its sponsors, each where it goes", () => {
		const many = Array.from({ length: 12 }, (_, i) => ({ text: `T${i}` }));
		const plan = adPlanFor("CHA", COLORS, [
			...many.map((a) => ({ ...a, on: ["table" as const] })),
			...["B0", "B1", "B2", "B3"].map((text) => ({
				text,
				on: ["basket" as const],
			})),
			{ text: "Arm", on: ["arm"] },
			{ text: "Pad", on: ["pad"] },
			{ text: "Left", on: ["plate"] },
			{ text: "Right", on: ["plate"] },
		]);
		assert.deepEqual(names(plan, "table"), [
			...many.map((a) => a.text),
			"name",
		]);
		assert.deepEqual(names(plan, "basket"), ["B0", "B1", "B2", "B3", "name"]);
		assert.strictEqual(plan.arm!.text, "ARM");
		assert.strictEqual(plan.pad!.text, "PAD");
		assert.deepEqual(
			plan.plates.map((ad) => ad.text),
			["LEFT", "RIGHT"],
		);
		// (None of those that stay put takes turns on a board.)
		assert.strictEqual(plan.ads.length, 16);
		// (The baskets, on a list of their own, half as fast.)
		assert.strictEqual(adOn(plan, "table", 1), "ad1");
		assert.strictEqual(adOn(plan, "basket", 1), "ad12");
		assert.strictEqual(adOn(plan, "basket", 2), "ad13");
		assert.strictEqual(adOf(plan.ads, "ad13")!.text, "B1");
	});

	test("a board with too few of its own: the building's others after them", () => {
		const plan = adPlanFor("PHO", COLORS, [
			{ text: "a", on: ["table"] },
			{ text: "b" },
			{ text: "c", on: ["basket"] },
		]);
		assert.deepEqual(names(plan, "table").slice(0, 2), ["A", "B"]);
		assert.include(names(plan, "table"), "C");
		// (Fewer than ADS_SHOWN in the whole building: a made-up one too.)
		assert.strictEqual(plan.ads.length, ADS_SHOWN);
	});

	test("an old building's signs: those said to be on its table and its balcony, no others", () => {
		const plan = adPlanFor(
			"PHI",
			COLORS,
			[
				{ text: "foot", on: ["boardFoot"] },
				{ text: "table", on: ["table"] },
				{ text: "front", on: ["ribbon"] },
				{ text: "anywhere" },
			],
			undefined,
			true,
		);
		const texts = (ads: { text: string }[]) => ads.map((ad) => ad.text);
		assert.deepEqual(texts(plan.painted!.table), ["TABLE"]);
		assert.deepEqual(texts(plan.painted!.ribbon), ["FRONT"]);
		assert.deepEqual(texts(plan.painted!.unders), ["FOOT"]);
	});
});
