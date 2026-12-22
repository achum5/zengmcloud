import type { CourtStyle } from "./types.ts";

// WHAT COLOR EACH OF A COURT'S LINES IS PAINTED: all of them one color, or
// some of them their own, as NBA floors have them - a black free-throw
// circle on a floor with white lines, the arc in a team's gold.

export const COURT_LINES = {
	// The boundary, half court, and the hash marks on the sidelines.
	edge: "Boundary",
	center: "Center circle",
	arc: "Three-point line",
	// The lane, and the marks along it.
	lane: "Lane",
	// (Out past the free throw line.)
	circle: "Free throw circle",
	// What is on the lane's own paint: the circle's dashed half, the
	// restricted area, the sides of an old lane.
	key: "Inside the lane",
} as const;
export type CourtLineName = keyof typeof COURT_LINES;
// (And the sides of the old 12 ft lane, inside a pro floor's 16 ft one: in
// `key`, on a floor that has them.)
export type CourtLinePart = CourtLineName | "inner";

// A floor's: "" for a floor with none drawn (they are in its picture).
export type CourtInk = {
	all: string;
	own?: CourtStyle["lineColors"];
	inner?: boolean;
};

export const DEFAULT_LINES = "#f8f5f0";

export const courtInkOf = (court: CourtStyle | undefined): CourtInk =>
	court?.floorImageURL && court.floorLines === "picture"
		? { all: "" }
		: {
				all: court?.lines || DEFAULT_LINES,
				...(court?.lineColors ? { own: court.lineColors } : {}),
				...(court?.innerLane ? { inner: true } : {}),
			};

// One line's color - none, if it isn't on the floor.
export const courtInk = (
	ink: CourtInk,
	part: CourtLinePart,
): string | undefined => {
	if (!ink.all || (part === "inner" && !ink.inner)) {
		return undefined;
	}
	return ink.own?.[part === "inner" ? "key" : part] || ink.all;
};
