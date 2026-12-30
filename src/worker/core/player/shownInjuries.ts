import {
	coarseRowFacts,
	exemptFromCoarseRatings,
	seasonShownCoarse,
} from "../../../common/coarsenRating.ts";
import type { Player } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { coarseRules } from "../../util/proCollege.ts";
import coarsenInjuryDrops, {
	type ShownInjuryDrop,
} from "./coarsenInjuryDrops.ts";

// An injury as the player page (and a prospect's scouting report) shows it. Where the ratings are coarse, the
// ovr/pot drop is how far the tens digit fell rather than the exact loss.
export type ShownInjury = Omit<
	Player["injuries"][number],
	"ovrDrop" | "potDrop"
> & {
	ovrDrop?: ShownInjuryDrop;
	potDrop?: ShownInjuryDrop;
};

export const shownInjuries = (p: Player): ShownInjury[] => {
	const rules = coarseRules();
	const coarse =
		g.get("hideRatingsOnesDigit") && !exemptFromCoarseRatings(p.tid, rules);
	if (!coarse) {
		return p.injuries;
	}

	// (Each season as his ratings table shows it.)
	const facts = coarseRowFacts(p, rules);
	return p.injuries.map((injury, i) => ({
		...injury,
		...coarsenInjuryDrops(p, i, {
			fuzz: true,
			isExactSeason: (season) => !seasonShownCoarse(true, facts, season, rules),
		}),
	}));
};
