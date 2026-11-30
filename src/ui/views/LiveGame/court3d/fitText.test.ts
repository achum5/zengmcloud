import { assert, describe, test } from "vitest";
import type { ScoreBugPiece } from "../../../../common/types.ts";
import { roomOf } from "./fitText.ts";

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
