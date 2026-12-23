import { assert, describe, test } from "vitest";
import {
	readShoe,
	realShoeFor,
	realShoesOf,
	realShoesSchema,
	wornShoe,
} from "./realShoes.ts";
import { splitRealTeamInfo } from "./realTeamLooks.ts";

const LINK = (n: number) => `https://example.com/shoes/${n}.png`;

const FILE = {
	BOS: { region: "Boston" },
	shoes: {
		list: {
			"brand-a/high-one": {
				brand: "Brand A",
				name: "High One",
				picture: LINK(1),
			},
			"brand-b/low-two": {
				brand: "Brand B",
				name: "Low Two",
				picture: LINK(2),
			},
		},
		players: {
			someon01: { "1985": "brand-a/high-one", "1990": "brand-b/low-two" },
		},
	},
};

describe("real shoes", () => {
	test("kept apart from the teams, and read", () => {
		const { teams, shoes } = splitRealTeamInfo(FILE);
		assert.deepStrictEqual(teams, { BOS: { region: "Boston" } });
		const parsed = realShoesSchema.safeParse(shoes);
		assert.isTrue(parsed.success);
		assert.strictEqual(parsed.data?.list["brand-b/low-two"]?.name, "Low Two");

		// No players listed: none.
		const listOnly = realShoesSchema.safeParse({ list: FILE.shoes.list });
		assert.deepStrictEqual(listOnly.data?.players, {});
	});

	test("what can't be read is refused", () => {
		const bad = (shoes: unknown) => !realShoesSchema.safeParse(shoes).success;
		const shoe = FILE.shoes.list["brand-a/high-one"];
		// Not "brand/shoe".
		assert.isTrue(bad({ list: { "High One": shoe } }));
		// A picture written in, or no link at all.
		assert.isTrue(
			bad({
				list: {
					"brand-a/high-one": { ...shoe, picture: "data:image/png;base64,AA" },
				},
			}),
		);
		assert.isTrue(bad({ list: { "brand-a/x": { ...shoe, name: "" } } }));
		// A season that isn't a year, a shoe that isn't listed.
		assert.isTrue(
			bad({
				...FILE.shoes,
				players: { someon01: { "85": "brand-a/high-one" } },
			}),
		);
		const missing = realShoesSchema.safeParse({
			...FILE.shoes,
			players: { someon01: { "1985": "brand-c/gone" } },
		});
		assert.isFalse(missing.success);
		assert.include(missing.error?.issues[0]?.message, "brand-c/gone");
	});

	test("all a shoe says goes with its name", () => {
		const shoe = {
			brand: "A",
			name: "One",
			picture: LINK(1),
			cut: "high" as const,
			paint: true as const,
			colors: { color: "#112233", sole: "#ffffff", stripe: "#aabbcc" },
		};
		const { brand: _, name: __, ...rest } = shoe;
		assert.deepStrictEqual(readShoe(wornShoe(shoe)), rest);
		assert.strictEqual(
			wornShoe({ brand: "A", name: "One", picture: LINK(1) }),
			LINK(1),
		);
		assert.deepStrictEqual(readShoe("pic:abc"), { picture: "pic:abc" });
		// What makes no sense is left out.
		assert.deepStrictEqual(readShoe(`${LINK(1)}#cut=clog&colors=1-2-3`), {
			picture: LINK(1),
		});
		// A shoe commonly worn that isn't listed.
		assert.isFalse(
			realShoesSchema.safeParse({
				...FILE.shoes,
				common: { "1985": { "brand-c/gone": 1 } },
			}).success,
		);
	});

	test("his, season by season", () => {
		const shoes = realShoesSchema.parse(FILE.shoes);
		const his = realShoesOf(shoes, "someon01");
		assert.deepStrictEqual(his, { "1985": LINK(1), "1990": LINK(2) });
		assert.isUndefined(realShoesOf(shoes, "nobody01"));
		assert.isUndefined(realShoesOf(shoes, undefined));

		// From the season listed until the next.
		assert.isUndefined(realShoeFor(his, 1984));
		assert.strictEqual(realShoeFor(his, 1985), LINK(1));
		assert.strictEqual(realShoeFor(his, 1989), LINK(1));
		assert.strictEqual(realShoeFor(his, 1990), LINK(2));
		assert.strictEqual(realShoeFor(his, 2001), LINK(2));
		assert.isUndefined(realShoeFor(undefined, 1990));
		assert.isUndefined(realShoeFor({ "1990": "not a link" }, 1990));
	});
});
