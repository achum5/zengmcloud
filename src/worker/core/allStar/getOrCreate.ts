import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { getSyncEngine } from "../sync/engineHolder.ts";
import pick from "./pick.ts";

// For a page. (In an online league one only shows them, as nothing it writes
// gets to anybody else: see pickWhenNext.)
const getOrCreate = async (season: number) => {
	if (season === g.get("season") && !getSyncEngine()) {
		await pick();
	}
	return idb.merged.allStars.get(season);
};

export default getOrCreate;
