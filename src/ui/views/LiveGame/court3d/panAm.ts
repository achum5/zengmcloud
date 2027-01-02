import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";

export const atPanAm = (
	home: { abbrev?: string; region?: string } | undefined,
	sid: number | undefined,
	season: number | undefined,
) =>
	season === 2026 &&
	sid !== undefined &&
	BUILT_IN_ABBREVS[sid] === "LCR" &&
	home?.abbrev === "LCR" &&
	(home.region === "Las Cruces" || home.region === "New Mexico State");

// Approximate feet from the July ticket photo, rectified to 94 by 50.
export const panAmFloor = {
	logo: { x: 36, y: 17, width: 22, height: 16 },
	conferenceX: 16.8,
	sponsorX: 61,
	sponsorY: 44,
} as const;
