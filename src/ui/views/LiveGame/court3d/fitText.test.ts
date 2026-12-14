import { assert, describe, test } from "vitest";
import type { ScoreBugPiece } from "../../../../common/types.ts";
import { clipOf, roomOf } from "./fitText.ts";

const bug = (pieces: ScoreBugPiece[], width = 1000, height = 100) => ({
	width,
	height,
	pieces,
});

describe("roomOf", () => {
	test("the period stops short of the clock's pill drawn beside it", () => {
		// (ESPN's: the period's box ends two units short of the pill.)
		const b = bug(
			[
				{ show: "period", x: 1204, y: 2, w: 110, h: 96, size: 58 },
				{
					show: "box",
					x: 1316,
					y: 16,
					w: 294,
					h: 64,
					background: "#ececec",
					radius: 32,
				},
				{
					show: "clock",
					x: 1316,
					y: 17,
					w: 294,
					h: 64,
					size: 60,
					align: "center",
				},
			],
			1754,
			174,
		);
		const period = roomOf(b, 0);
		assert.strictEqual(period.origin, "left");
		// Up to its box as drawn ("4TH" left alone)...
		assert.strictEqual(period.fits, 110);
		// ...and anything longer clear of the pill.
		assert.isBelow(period.room, 110 - 3);
		assert.isAbove(period.room, 100);
		// The clock, clear of the pill's rounded ends.
		const clock = roomOf(b, 2);
		assert.strictEqual(clock.fits, 294);
		assert.isBelow(clock.room, 294 - 2 * 14);
		assert.isAbove(clock.room, 294 - 2 * 20);
	});

	test("a panel edge its lettering crosses as drawn is no bound", () => {
		const b = bug([
			{
				show: "box",
				x: 470,
				y: 50,
				w: 150,
				h: 50,
				background: "linear-gradient(#333, #111)",
			},
			{
				show: "shotClock",
				x: 440,
				y: 50,
				w: 110,
				h: 50,
				size: 44,
				align: "center",
			},
		]);
		assert.strictEqual(roomOf(b, 1).room, 110);
	});

	test("a BONUS mark, which comes and goes, takes nothing", () => {
		const b = bug([
			{
				show: "awayFouls",
				x: 0,
				y: 0,
				w: 364,
				h: 58,
				size: 42,
				align: "center",
			},
			{
				show: "awayBonus",
				x: 211,
				y: 10,
				w: 137,
				h: 42,
				background: "#e3cd2a",
			},
		]);
		assert.strictEqual(roomOf(b, 0).fits, 364);
	});

	test("in a disc, clear of where it curves in", () => {
		const b = bug([
			{
				show: "box",
				x: 410,
				y: 14,
				w: 62,
				h: 62,
				background: "#7d0f17",
				radius: 31,
			},
			{ show: "period", x: 404, y: 8, w: 74, h: 74, size: 46, align: "center" },
		]);
		const { room } = roomOf(b, 1);
		assert.isAbove(room, 36);
		assert.isBelow(room, 52);
	});
});

describe("clipOf", () => {
	// March Madness's round box: the two lines drawn round "NCAA EAST" over
	// "1ST ROUND" reach the box's own top, and lost the tops of their
	// letters - cut off by the black panel under them now.
	const mm = bug(
		[
			{
				show: "box",
				x: 748.8,
				y: 0,
				w: 412.2,
				h: 54,
				background: "linear-gradient(180deg, #3c3c3f, #030303)",
			},
			{
				show: "series",
				x: 944,
				y: 9.55,
				w: 211,
				h: 40,
				size: 22.93,
				lines: 2,
				letters: 17,
				sub: 18.14,
				subRaise: 3.6,
			},
			{ show: "image", x: 950, y: 10, w: 40, h: 30 },
			{
				show: "awayTimeouts",
				x: 950,
				y: 30.6,
				w: 200,
				h: 2.5,
				color: "#ffffff",
			},
		],
		1161,
		54,
	);

	test("lettering is cut off up and down by the panel it's written on", () => {
		const clip = clipOf(mm, 1);
		assert.isDefined(clip);
		assert.closeTo(clip!.top, 9.55, 1e-9);
		assert.closeTo(clip!.bottom, 4.45, 1e-9);
	});

	test("its own background, a picture, marks: cut off by their box", () => {
		assert.isUndefined(clipOf(mm, 0));
		assert.isUndefined(clipOf(mm, 2));
		assert.isUndefined(clipOf(mm, 3));
	});

	test("never past the bug, nor less than its own box", () => {
		const b = bug([
			{ show: "awayName", x: 10, y: -4, w: 300, h: 60, size: 40 },
			{ show: "homeName", x: 400, y: -10, w: 300, h: 120, size: 40 },
		]);
		assert.isUndefined(clipOf(b, 1));
		const above = clipOf(b, 0);
		assert.strictEqual(above?.top, 0);
		assert.strictEqual(above?.bottom, 44);
	});
});
