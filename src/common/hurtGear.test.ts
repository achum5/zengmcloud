import { assert, describe, test } from "vitest";
import { hurtPartOf, hurtsOf } from "./hurtGear.ts";

describe("hurtGear", () => {
	test("the part of him, from the injury's name", () => {
		assert.strictEqual(hurtPartOf("Torn ACL"), "knee");
		assert.strictEqual(hurtPartOf("Patellar Tendinitis"), "knee");
		assert.strictEqual(hurtPartOf("Torn Achilles Tendon"), "ankle");
		assert.strictEqual(hurtPartOf("Strained Hamstring"), "thigh");
		assert.strictEqual(hurtPartOf("Fractured Finger"), "hand");
		assert.strictEqual(hurtPartOf("Fractured Nose"), "nose");
		assert.strictEqual(hurtPartOf("Bruised Eye"), "eye");
		assert.strictEqual(hurtPartOf("Lacerated Eyelid"), "eye");
		assert.strictEqual(hurtPartOf("Torn Bicep"), "arm");
		assert.strictEqual(hurtPartOf("Fractured Arm"), "arm");
		assert.strictEqual(hurtPartOf("Strained Rotator Cuff"), "shoulder");
		assert.strictEqual(hurtPartOf("Peroneal Tendinitis"), "ankle");
		assert.isUndefined(hurtPartOf("Herniated Disc"));
		assert.isUndefined(hurtPartOf("Concussion"));
		assert.isUndefined(hurtPartOf("Sore Back"));
		assert.isUndefined(hurtPartOf("Healthy"));
	});

	test("this season's and the last's, an eye of any year", () => {
		const injuries = [
			{ season: 2019, games: 2, type: "Bruised Eye" },
			{ season: 2024, games: 9, type: "Sprained Knee" },
			{ season: 2026, games: 111, type: "Torn ACL" },
			{ season: 2027, games: 5, type: "Sore Back" },
			{ season: 2027, games: 6, type: "Sprained Wrist" },
		];
		assert.deepEqual(
			hurtsOf(
				{ injury: { type: "Healthy", gamesRemaining: 0 }, injuries },
				2027,
			),
			[
				{ part: "eye", n: 0, games: 2, ago: 8 },
				{ part: "knee", n: 2, games: 111, ago: 1 },
				{ part: "wrist", n: 4, games: 6, ago: 0 },
			],
		);
		// Playing through the last of them.
		assert.deepEqual(
			hurtsOf(
				{ injury: { type: "Sprained Wrist", gamesRemaining: 3 }, injuries },
				2027,
			)?.at(-1),
			{ part: "wrist", n: 4, games: 6, ago: 0, now: true },
		);
		// Picked up in the game being played: not worn in it.
		assert.strictEqual(
			hurtsOf(
				{ injury: { type: "Sprained Wrist", gamesRemaining: 6 }, injuries },
				2027,
			)?.length,
			2,
		);
		assert.isUndefined(hurtsOf({ injuries: [] }, 2027));
		assert.isUndefined(hurtsOf({}, 2027));
	});
});
