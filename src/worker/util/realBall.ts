import fastDeepEqual from "fast-deep-equal";
import g from "./g.ts";
import type { RealBalls } from "../../common/realBall.ts";

// THE REAL GAME BALLS REAL TEAM INFO LISTS (see common/realBall.ts), put on
// in a real players league as the league's (realBalls): put on as its teams'
// looks are - in a new real players league, each new season, and by Apply
// Team Info. Nothing listed: the league's are left as they are. True:
// anything changed.
export const applyRealBalls = async (
	balls: RealBalls | undefined,
	save: (attributes: { realBalls: RealBalls }) => Promise<unknown>,
): Promise<boolean> => {
	if (balls === undefined) {
		return false;
	}
	const had = Object.hasOwn(g, "realBalls") ? g.get("realBalls") : {};
	if (fastDeepEqual(had, balls)) {
		return false;
	}
	await save({ realBalls: balls });
	return true;
};

// The league's ball for a season's games, if it has a real one.
export const leagueBalls = (): RealBalls | undefined =>
	Object.hasOwn(g, "realBalls") ? g.get("realBalls") : undefined;
