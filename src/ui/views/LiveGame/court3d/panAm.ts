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
