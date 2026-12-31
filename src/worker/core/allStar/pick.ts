import { wait } from "../../../common/wait.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { advancesHere } from "../sync/advanceLease.ts";
import create from "./create.ts";
import nextGameIsAllStar from "./nextGameIsAllStar.ts";

let picking = false;

// This season's All-Stars, picked if their game is next and nobody has been yet.
const pick = async () => {
	const season = g.get("season");
	if (!(await nextGameIsAllStar())) {
		return;
	}
	let allStars = await idb.cache.allStars.get(season);

	// Race condition if this function is called twice at the same time, resulting in two All-Star awards being given per player, except for this lock check which will wait for the 1st one to finish
	let numTimesWaited = 0;
	while (!allStars && picking && numTimesWaited < 10) {
		await wait(100);
		allStars = await idb.cache.allStars.get(season);
		numTimesWaited += 1;
	}

	// (A league mate's come with the league: see pickWhenNext.)
	if (!allStars && advancesHere()) {
		picking = true;
		try {
			await idb.cache.allStars.put(await create({}));
		} finally {
			picking = false;
		}
	}
};

export default pick;
