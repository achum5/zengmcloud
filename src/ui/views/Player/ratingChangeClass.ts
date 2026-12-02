import { onShownScale } from "../../../common/coarsenRating.ts";

// Which way a rating moved since the ratings row before it, as the class that
// tints its cell in the player page's Ratings table. It compares the numbers
// on screen (the tens digits, when ratings are coarse), so it shows nothing the
// table doesn't already; it just saves comparing them. A draft-year row shown
// exact next to a coarse rookie row is put on the rookie row's scale first,
// like the progs at the top of the page.
//
// The names are written out whole: the live CSS drops any class it can't find
// spelled out in the JS.
export const ratingChangeClass = (
	now: unknown,
	previous: unknown,
	nowCoarse: boolean,
	previousCoarse: boolean,
): "rating-up" | "rating-down" | undefined => {
	if (typeof now !== "number" || typeof previous !== "number") {
		return;
	}
	const before = onShownScale(previous, previousCoarse, nowCoarse);
	if (before === undefined) {
		return;
	}
	if (now > before) {
		return "rating-up";
	}
	if (now < before) {
		return "rating-down";
	}
};
