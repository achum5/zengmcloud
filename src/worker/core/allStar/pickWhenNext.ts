import { g } from "../../util/index.ts";
import { advancesHere } from "../sync/advanceLease.ts";
import getOrCreate from "./getOrCreate.ts";
import nextGameIsAllStar from "./nextGameIsAllStar.ts";

// In an online league the All-Stars are picked as soon as their game is next,
// where the league is simmed, and go out with what got it there. (Alone they are
// picked when they're first looked at. Here each league mate who looked had
// picked, and shuffled, some of their own.)
const pickWhenNext = async () => {
	if (advancesHere() && (await nextGameIsAllStar())) {
		await getOrCreate(g.get("season"));
	}
};

export default pickWhenNext;
