import g from "./g.ts";

// This device's coach in the college coaching carousel
// (core/collegeLevel/carousel.ts): fired and still to pick a school or apply
// for a job, with offers standing, or with openings he could apply for.
export const collegeCarouselState = ():
	| "fired"
	| "offers"
	| "openings"
	| undefined => {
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
	if (carousel.fired && !carousel.applied?.length) {
		return "fired";
	}
	return carousel.offers.length > 0
		? "offers"
		: carousel.openings?.length
			? "openings"
			: undefined;
};
