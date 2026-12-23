import { PHASE } from "../../../common/constants.ts";
import { g } from "../../util/index.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { timeBetweenGames } from "../../../common/timeBetweenGames.ts";
import { getContractSummary } from "../contract/index.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { shownTradableOn, waitingToBeTraded } from "../game/tradableOn.ts";

const isUntradable = (
	p: PlayerWithoutKey,
):
	| {
			untradable: false;
			untradableMsg?: string;
	  }
	| {
			untradable: true;
			untradableMsg: string;
	  } => {
	if (!g.get("godMode")) {
		const contract = getContractSummary(p);
		if (
			contract &&
			contract.exp <= g.get("season") &&
			g.get("phase") > PHASE.PLAYOFFS &&
			g.get("phase") < PHASE.FREE_AGENCY
		) {
			// If the season is over, can't trade players whose contracts are expired
			return {
				untradable: true,
				untradableMsg: "Cannot trade expired contracts",
			};
		}

		if (waitingToBeTraded(p)) {
			// Can't trade players who recently were signed or traded
			const on = shownTradableOn(p);
			return {
				untradable: true,
				untradableMsg:
					on !== undefined
						? `Cannot trade recently-acquired player until ${formatGameDate(on, "withYear")}`
						: p.daysUntilTradable !== undefined
							? `Cannot trade recently-acquired player for ${
									p.daysUntilTradable
								} more ${p.daysUntilTradable === 1 ? "day" : "days"}`
							: `Cannot trade recently-acquired player for ${
									p.gamesUntilTradable
								} more ${timeBetweenGames(p.gamesUntilTradable)}`,
			};
		}
	}

	return {
		untradable: false,
	};
};

export default isUntradable;
