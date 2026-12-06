import g from "./g.ts";

// This device's coach in the college coaching carousel
// (core/collegeLevel/carousel.ts): fired and still to pick a school, or
// with offers standing.
export const collegeCarouselState = (): "fired" | "offers" | undefined => {
	const carousel = g.get("collegeCarousel");
	const userSid = g.get("userSid");
	if (
		!g.get("collegeLevel") ||
		!carousel ||
		userSid === undefined ||
		carousel.sid !== userSid
	) {
		return;
	}
	if (carousel.fired) {
		return "fired";
	}
	return carousel.offers.length > 0 ? "offers" : undefined;
};
