import { assert, describe, test } from "vitest";
import { benchTid, lightParts, slotFill } from "./confMarks.ts";
import { checkCourt } from "../../common/courtFile.ts";
import type { CourtConfSlot } from "../../common/types.ts";

const slot: CourtConfSlot = {
	conf: "SEC",
	x: 14,
	y: 25,
	w: 9,
	h: 5,
	rot: -90,
	mark: "https://x/FAY-1.png",
	logo: "https://x/sec.png",
	ink: "#f8f8f8",
};

describe("conference marks on a school's floor", () => {
	test("still in the conference the floor was painted for: the mark as painted", () => {
		assert.deepEqual(
			slotFill(slot, { key: "SEC", imgURL: "https://x/sec.png" }),
			{ kind: "mark", href: "https://x/FAY-1.png" },
		);
	});
	test("moved: the new conference's logo", () => {
		assert.deepEqual(
			slotFill(slot, { key: "B1G", imgURL: "https://x/big-ten.png" }),
			{ kind: "logo", src: "https://x/big-ten.png" },
		);
	});
	test("same conference with a new logo: the new logo", () => {
		assert.deepEqual(
			slotFill(slot, { key: "SEC", imgURL: "https://x/sec-new.png" }),
			{ kind: "logo", src: "https://x/sec-new.png" },
		);
	});
	test("no conference, or one with no logo: bare floor", () => {
		assert.isUndefined(slotFill(slot, undefined));
		assert.isUndefined(slotFill(slot, { key: undefined, imgURL: "" }));
	});
	test("a logo's light parts", () => {
		// dark, white, transparent, dark
		const px = new Uint8ClampedArray([
			10, 20, 60, 255, 255, 255, 255, 255, 0, 0, 0, 0, 10, 20, 60, 255,
		]);
		assert.deepEqual([...lightParts(px)], [0, 1, 0, 0]);
		// all light: all main parts
		const pale = new Uint8ClampedArray([
			250, 250, 250, 255, 240, 240, 240, 255,
		]);
		assert.deepEqual([...lightParts(pale)], [0, 0]);
	});
	test("a court file's confSlots are checked", () => {
		assert.isObject(
			checkCourt({ floorImageURL: "https://x/a.jpg", confSlots: [slot] }),
		);
		assert.isString(checkCourt({ confSlots: [{ ...slot, x: "14" }] }));
		assert.isString(checkCourt({ confSlots: [{ x: 1, y: 1, w: 1, h: 1 }] }));
		assert.isString(checkCourt({ confSlots: [{ ...slot, color: "#fff" }] }));
	});
});

describe("the two teams' logos on a neutral floor", () => {
	test("each in front of its own bench: the home side's on the right", () => {
		const teams = [{ tid: -1003 }, { tid: -1040 }];
		assert.strictEqual(benchTid({ bench: "right" }, teams), -1003);
		assert.strictEqual(benchTid({ bench: "left" }, teams), -1040);
		assert.isUndefined(benchTid({ bench: "left" }, [{ tid: 5 }]));
	});
});
