import type { FaceConfig } from "facesjs";
import { assert, describe, test } from "vitest";
import type { Hurt } from "../../../../common/hurtGear.ts";
import { courtFace, faceInGear } from "./courtFace.ts";
import { onFaceOf, wornOnHead } from "./faceLayers.ts";

const face = (glasses = "none", accessories = "none") =>
	({
		glasses: { id: glasses },
		accessories: { id: accessories },
		teamColors: ["#112233", "#ffffff", "#000000"],
	}) as unknown as FaceConfig;
const S = 2026;

describe("what a player plays in on his face", () => {
	test("nothing on it: his face as it is", () => {
		const his = face();
		assert.strictEqual(faceInGear(1, his, { season: S }), his);
	});

	test("his glasses are goggles, unless picked off", () => {
		const his = face("glasses2-black");
		const on = faceInGear(1, his, { season: S });
		assert.strictEqual(onFaceOf(on), "goggles");
		assert.strictEqual(wornOnHead(on, undefined)?.eyes?.kind, "goggles");
		// (A coach's, off the court, are glasses.)
		assert.strictEqual(wornOnHead(his, undefined)?.eyes?.kind, "half");
		const off = faceInGear(1, his, { gear: { goggles: false }, season: S });
		assert.isUndefined(wornOnHead(off, undefined));
		// (The same one again for the same: his head is not made twice.)
		assert.strictEqual(faceInGear(1, his, { gear: {}, season: S }), on);
	});

	test("a mask over a broken nose, clear or black; as picked over that", () => {
		const nose = { part: "nose", games: 10, ago: 0 } as unknown as Hurt;
		const his = face();
		const seen = new Set<string | undefined>();
		for (let pid = 0; pid < 60; pid++) {
			seen.add(onFaceOf(faceInGear(pid, his, { hurt: [nose], season: S })));
			assert.strictEqual(
				onFaceOf(faceInGear(pid, his, { hurt: [nose], season: 1995 })),
				"clear",
			);
		}
		assert.deepEqual([...seen].sort(), ["black", "clear"]);
		assert.strictEqual(
			onFaceOf(faceInGear(1, his, { gear: { mask: "black" }, season: 1995 })),
			"black",
		);
		assert.strictEqual(
			faceInGear(1, his, { gear: { mask: false }, hurt: [nose], season: S }),
			his,
		);
	});

	test("a face that has a mask on it keeps it, unless picked off", () => {
		const his = face("facemask");
		assert.isOk(wornOnHead(faceInGear(1, his, { season: S }), undefined)?.mask);
		assert.isUndefined(
			wornOnHead(
				faceInGear(1, his, { gear: { mask: false }, season: S }),
				undefined,
			),
		);
	});

	test("the court's face and the head made ahead are one", () => {
		const player = { face: face("glasses1-primary"), age: 25 };
		assert.strictEqual(courtFace(3, player, S), courtFace(3, player, S));
		const plain = { face: face() };
		assert.strictEqual(courtFace(3, plain, S), plain);
	});
});
