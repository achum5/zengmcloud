import fastDeepEqual from "fast-deep-equal";
import g from "./g.ts";
import type { RealTrophyShapes } from "../../common/realTrophyShapes.ts";

// THE CHAMPIONSHIP TROPHY'S SHAPES REAL TEAM INFO LISTS (see common/
// realTrophyShapes.ts), put on in a real players league as the league's, as
// its game balls are (see realBall.ts). Nothing listed: the league's are
// left as they are. True: anything changed.
export const applyRealTrophyShapes = async (
	shapes: RealTrophyShapes | undefined,
	save: (attributes: {
		realTrophyShapes: RealTrophyShapes;
	}) => Promise<unknown>,
): Promise<boolean> => {
	if (
		shapes === undefined ||
		fastDeepEqual(leagueTrophyShapes() ?? {}, shapes)
	) {
		return false;
	}
	await save({ realTrophyShapes: shapes });
	return true;
};

export const leagueTrophyShapes = (): RealTrophyShapes | undefined =>
	Object.hasOwn(g, "realTrophyShapes") ? g.get("realTrophyShapes") : undefined;
