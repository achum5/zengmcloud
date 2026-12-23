import { assert, describe, test } from "vitest";
import {
	cleanPlayerGear,
	cleanTeamGear,
	gearHex,
	piecesOf,
} from "./playerGear.ts";

describe("cleanPlayerGear", () => {
	test("keeps what can be worn", () => {
		const gear = {
			sleeve: { arm: "shoot", length: "forearm", color: "team2" },
			wrist: null,
			tights: { legs: "L", color: "#AABBCC" },
			knee: { legs: "RL", color: "white" },
			sock: "black",
			shoe: { color: "team1", sole: "white", stripe: "#112233" },
		};
		assert.deepEqual(cleanPlayerGear(gear), {
			sleeve: { arm: "shoot", length: "forearm", color: "team2" },
			wrist: null,
			tights: { legs: "L", color: "#aabbcc" },
			knee: { legs: "RL", color: "white" },
			sock: "black",
			shoe: { color: "team1", sole: "white", stripe: "#112233" },
		});
	});

	test("drops what can't", () => {
		assert.deepEqual(
			cleanPlayerGear({
				sleeve: { arm: "left", length: "full", color: "black" },
				wrist: { arms: "RL", color: "red" },
				tights: { legs: "R", color: "#12" },
				sock: "#12345",
				shoe: { color: "black", sole: "white" },
				cape: { color: "black" },
				knee: { legs: "R", color: "team3" },
			}),
			{ knee: { legs: "R", color: "team3" } },
		);
		assert.isUndefined(cleanPlayerGear({ sleeve: { arm: "both" } }));
		assert.isUndefined(cleanPlayerGear("sleeve"));
		assert.isUndefined(cleanPlayerGear(null));
		assert.isUndefined(cleanPlayerGear([]));
	});

	test("a real shoe's picture, by link or kept picture", () => {
		const shoe = { color: "white", sole: "white", stripe: "black" } as const;
		for (const art of ["pic:abc-12", "https://example.com/shoe.png"]) {
			assert.deepEqual(cleanPlayerGear({ shoe: { ...shoe, art } }), {
				shoe: { ...shoe, art },
			});
		}
		for (const art of ["pic:", "javascript:alert(1)", "pic:a b", 5]) {
			assert.deepEqual(cleanPlayerGear({ shoe: { ...shoe, art } }), {
				shoe,
			});
		}
	});

	test("a second pair of shoes for the road", () => {
		const shoe = { color: "white", sole: "white", stripe: "black" } as const;
		const shoeRoad = {
			color: "black",
			sole: "team1",
			stripe: "white",
		} as const;
		assert.deepEqual(cleanPlayerGear({ shoe, shoeRoad }), { shoe, shoeRoad });
		// (On its own: his own shoes at home.)
		assert.deepEqual(cleanPlayerGear({ shoeRoad }), { shoeRoad });
		assert.deepEqual(cleanPlayerGear({ shoe, shoeRoad: { color: "black" } }), {
			shoe,
		});
	});

	test("the rest of what he can wear", () => {
		const gear = {
			sockTop: "high",
			sockStripes: { n: 3, color: "team1", middle: "white" },
			calf: { legs: "L", color: "black" },
			tee: "white",
			cut: "low",
			elbow: { arms: "R", color: "white" },
			tape: { hands: "RL" },
			ankle: null,
			mask: true,
			goggles: false,
			shorts: "short",
		} as const;
		assert.deepEqual(cleanPlayerGear(gear), gear);
		assert.isUndefined(
			cleanPlayerGear({
				sockTop: "knee",
				sockStripes: { n: 4 },
				calf: { legs: "LR" },
				tee: "see-through",
				cut: "boot",
				tape: { hands: "all" },
				mask: "gold",
				goggles: "clear",
				shorts: "below",
			}),
		);
		assert.deepEqual(cleanPlayerGear({ mask: "black" }), { mask: "black" });
	});

	test("sock stripes: none, or two or three", () => {
		assert.deepEqual(cleanPlayerGear({ sockStripes: null }), {
			sockStripes: null,
		});
		assert.deepEqual(cleanPlayerGear({ sockStripes: { n: 2 } }), {
			sockStripes: { n: 2 },
		});
		// (Two stripes have no middle one.)
		assert.deepEqual(
			cleanPlayerGear({ sockStripes: { n: 2, middle: "black" } }),
			{ sockStripes: { n: 2 } },
		);
		assert.isUndefined(
			cleanPlayerGear({ sockStripes: { n: 3, color: "plaid" } }),
		);
	});

	test("how far down tights come, how wide a wristband is", () => {
		assert.deepEqual(
			cleanPlayerGear({
				tights: { legs: "R", length: "three" },
				wrist: { arms: "RL", color: "black", width: "long" },
			}),
			{
				tights: { legs: "R", length: "three" },
				wrist: { arms: "RL", color: "black", width: "long" },
			},
		);
		assert.deepEqual(
			cleanPlayerGear({
				tights: { legs: "R", length: "ankle" },
				knee: { legs: "L", length: "three" },
				wrist: { arms: "L", width: "huge" },
				elbow: { arms: "L", width: "long" },
			}),
			{
				tights: { legs: "R" },
				knee: { legs: "L" },
				wrist: { arms: "L" },
				elbow: { arms: "L" },
			},
		);
	});

	test("a sleeve on the upper arm alone", () => {
		assert.deepEqual(
			cleanPlayerGear({ sleeve: { arm: "shoot", length: "upper" } }),
			{ sleeve: { arm: "shoot", length: "upper" } },
		);
		assert.isUndefined(
			cleanPlayerGear({ sleeve: { arm: "shoot", length: "biceps" } }),
		);
	});

	test("what is on a knee; which fingers are taped, in what", () => {
		assert.deepEqual(
			cleanPlayerGear({
				knee: { legs: "RL", style: "brace" },
				tape: { hands: "R", fingers: 16, color: "black" },
			}),
			{
				knee: { legs: "RL", style: "brace" },
				tape: { hands: "R", fingers: 16, color: "black" },
			},
		);
		assert.deepEqual(
			cleanPlayerGear({
				knee: { legs: "RL", style: "cast" },
				tape: { hands: "R", fingers: 64 },
			}),
			{ knee: { legs: "RL" }, tape: { hands: "R" } },
		);
		assert.deepEqual(cleanPlayerGear({ tape: { hands: "L", fingers: 0.5 } }), {
			tape: { hands: "L" },
		});
	});

	test("a piece with no color: his gear's own", () => {
		const gear = {
			sleeve: { arm: "shoot", length: "full" },
			tights: { legs: "RL" },
			wrist: { arms: "L" },
		} as const;
		assert.deepEqual(cleanPlayerGear(gear), gear);
	});

	test("his hand is kept with it, and stays his own", () => {
		assert.deepEqual(cleanPlayerGear({ hand: "L" }), { hand: "L" });
		assert.deepEqual(cleanPlayerGear({ hand: "R", sock: "white" }), {
			hand: "R",
			sock: "white",
		});
		assert.isUndefined(cleanPlayerGear({ hand: "left" }));
		assert.isUndefined(cleanPlayerGear({ hand: "RL" }));
		// The pieces without it: nothing, a hand alone.
		assert.isUndefined(piecesOf({ hand: "L" }));
		assert.isUndefined(piecesOf(undefined));
		assert.deepEqual(piecesOf({ hand: "L", sock: "white" }), {
			sock: "white",
		});
	});

	test("colors follow his team", () => {
		const colors = ["#010101", "#020202", "#030303"] as const;
		assert.strictEqual(gearHex("team1", colors), "#010101");
		assert.strictEqual(gearHex("team3", colors), "#030303");
		assert.strictEqual(gearHex("#abcdef", colors), "#abcdef");
	});
});

describe("cleanTeamGear", () => {
	test("keeps what a team can wear, home and road", () => {
		const shoe = { color: "black", sole: "white", stripe: "team1" } as const;
		assert.deepEqual(
			cleanTeamGear({
				home: { gear: "white", sock: "white", shoe },
				road: { gear: "#101010", sock: "purple", shoe: { color: "black" } },
				third: { gear: "black" },
			}),
			{
				home: { gear: "white", sock: "white", shoe },
				road: { gear: "#101010" },
			},
		);
		assert.deepEqual(
			cleanTeamGear({
				home: { sockStripes: null },
				road: { sockStripes: { n: 3, middle: "black" } },
			}),
			{
				home: { sockStripes: null },
				road: { sockStripes: { n: 3, middle: "black" } },
			},
		);
		assert.isUndefined(cleanTeamGear({ home: {}, road: { sock: 3 } }));
		assert.isUndefined(cleanTeamGear(null));
	});

	test("whose each piece is: a mark's link, or none", () => {
		const mark = "https://example.com/a.png";
		assert.deepStrictEqual(
			cleanPlayerGear({
				brands: { band: mark, sock: null, wrist: "a.png", cape: mark },
			}),
			{ brands: { band: mark, sock: null } },
		);
		assert.isUndefined(cleanPlayerGear({ brands: { wrist: 3 } }));
	});
});
