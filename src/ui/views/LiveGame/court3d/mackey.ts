import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";

export const atMackey = (
	home: { abbrev?: string; region?: string } | undefined,
	sid: number | undefined,
	season: number | undefined,
) =>
	season === 2026 &&
	sid !== undefined &&
	BUILT_IN_ABBREVS[sid] === "WLA" &&
	home?.abbrev === "WLA" &&
	(home.region === "West Lafayette" || home.region === "Purdue");

// Approximate center mark in court feet.
export const blockP =
	"M-8-6H7Q12-6 10-1Q8 3 4 3H-2L-2.5 4H0L-1 6H-11L-10 4H-8L-4-3.5H-9Z M1-3.5H5Q6-3.5 5-2L4-0.5H-0.5Z";

// The GPU paints the markings separately from the SVG hardwood.
export const mackeyLines = {
	lines: "#111111",
	lineColors: { key: "#ffffff" },
};

// The B faces the far sideline on the broadcast right. Mirror the entire
// mark around midcourt for the other lane. Measurements in mackey.md.
export const mackeyFloor = {
	baseline: "BOILERMAKERS",
	lanes: [
		{ x: 16, turn: -90 },
		{ x: 78, turn: 90 },
	],
} as const;
