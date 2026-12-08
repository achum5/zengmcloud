import limitRating from "./limitRating.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { RATINGS } from "../../../common/constants.ts";
import { randInt } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";

// `keepHeight`: every rating but height (a college level's high school
// classes, lowered to college level: collegeLevel/setup.ts lowerOvrBy).
const bonus = (p: PlayerWithoutKey, amount?: number, keepHeight = false) => {
	const ratings = last(p.ratings) as any;

	for (const key of RATINGS) {
		if (keepHeight && key === "hgt") {
			continue;
		}
		const boost = amount ?? randInt(0, 10);
		ratings[key] = limitRating(ratings[key] + boost);
	}
};

export default bonus;
