import { assert, test } from "vitest";
import { blankIn } from "./teamDayBlank.ts";

const line = (left: number, top: number, right: number) => ({
	left,
	top,
	right,
	bottom: top + 20,
});

test("the picture goes in the blank beside the short lines, never over a line", () => {
	// Two long lines over short ones, by the logo (0-130).
	const room = { left: 0, top: 0, right: 500, bottom: 220 };
	const ink = [
		{ left: 0, top: 0, right: 130, bottom: 220 },
		line(150, 0, 370),
		line(150, 22, 372),
		line(150, 44, 290),
		line(150, 66, 280),
		line(150, 100, 285),
		line(150, 122, 270),
		line(150, 144, 275),
	];
	const box = blankIn(room, ink)!;
	assert.isDefined(box);
	// (By the short lines, not out at the far side.)
	assert.isAtLeast(box.x, 290 + 12);
	assert.isAtMost(box.x, 290 + 48);
	assert.isAtMost(box.x + box.w, 500);
	assert.closeTo(box.w / box.h, 4 / 3, 0.01);
	assert.isAbove(box.w, 180);
	for (const r of ink) {
		const apart =
			r.right <= box.x ||
			r.left >= box.x + box.w ||
			r.bottom <= box.y ||
			r.top >= box.y + box.h;
		assert.isTrue(apart);
	}
});

test("no picture where the blank is too small for one", () => {
	const room = { left: 0, top: 0, right: 380, bottom: 220 };
	const ink = [
		{ left: 0, top: 0, right: 130, bottom: 220 },
		line(150, 0, 370),
		line(150, 22, 372),
		line(150, 44, 290),
		line(150, 66, 285),
		line(150, 100, 285),
	];
	assert.isUndefined(blankIn(room, ink));
});
