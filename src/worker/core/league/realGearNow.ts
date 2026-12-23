import { isSchoolTid } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { applyRealGear } from "../../util/realGear.ts";
import { applyRealShoes } from "../../util/realShoes.ts";
import { toUI } from "../../util/toUI.ts";
import setGameAttributes from "./setGameAttributes.ts";
import updateMeta from "./updateMeta.ts";

// THE REAL SHOES AND GEAR TEAM INFO LISTS PUT ON EVERY PLAYER IN THE LEAGUE,
// NOW (League Settings' button - see RealGearApply), its teams, names and
// uniforms left as they are: a real player in what he really wore, everybody
// else - every player of a random league - in what the league wore that
// season, with a maker he stays with (common/realShoes.ts shoeWornIn). What
// anyone picked for a player in Customize Player stays over it.

export const realGearListed = async (): Promise<boolean> =>
	(await getMetaAttribute("realShoes")) !== undefined ||
	(await getMetaAttribute("realGear")) !== undefined;

// How many players wear it: all there are in the league, free agents too.
export const applyRealGearNow = async (): Promise<number> => {
	if (!(await realGearListed())) {
		return 0;
	}
	await applyRealShoes(await getMetaAttribute("realShoes"), (x) =>
		setGameAttributes(x),
	);
	await applyRealGear(await getMetaAttribute("realGear"), (x) =>
		setGameAttributes(x),
	);
	await updateMeta();
	await toUI("realtimeUpdate", [["gameAttributes", "playerMovement"]]);
	return (
		await idb.cache.players.indexGetAll("playersByTid", [
			PLAYER.FREE_AGENT,
			Infinity,
		])
	).filter((p) => !isSchoolTid(p.tid)).length;
};
