import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";

export const atKohl = (
	home: { abbrev?: string; region?: string } | undefined,
	sid: number | undefined,
	season: number | undefined,
) =>
	season === 2026 &&
	sid !== undefined &&
	BUILT_IN_ABBREVS[sid] === "MAD" &&
	home?.abbrev === "MAD" &&
	(home.region === "Madison" || home.region === "Wisconsin");

export const kohlLines = { lines: "#ffffff" };

// Court feet, approximate from the overhead seating map.
export const motionW = "M-10-3Q-8-4-5-5L-3 1L-2-6L2-6.5L4 0L5-7L10-7L7 5L2 6L.2 1L-1 7L-6 8Z";

// Approximate placement in court feet, facing each sideline.
export const kohlDedications = [
	{ x: 24, y: 46, turn: 0 },
	{ x: 70, y: 4, turn: 180 },
] as const;

export const kohlStripeOpponent = (
	away: { region?: string; abbrev?: string } | undefined,
	sid: number | undefined,
) => sid !== undefined && BUILT_IN_ABBREVS[sid] === "ELA" &&
	away?.abbrev === "ELA" && away.region === "Michigan State";
