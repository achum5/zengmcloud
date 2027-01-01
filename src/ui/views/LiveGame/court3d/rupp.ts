import { BUILT_IN_ABBREVS } from "../../../../common/collegeLogo.ts";

export const atRupp = (
	home: { abbrev?: string; region?: string } | undefined,
	sid: number | undefined,
	season: number | undefined,
) =>
	season === 2026 &&
	sid !== undefined &&
	BUILT_IN_ABBREVS[sid] === "LEX" &&
	home?.abbrev === "LEX" &&
	(home.region === "Lexington" || home.region === "Kentucky");
