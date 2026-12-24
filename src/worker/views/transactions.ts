import { idb } from "../db/index.ts";
import type { EventBBGM } from "../../common/types.ts";
import { formatEventText } from "../util/formatEventText.ts";
import { feedAboutLeagueEvents } from "../util/socialFeed.ts";
import { defineView } from "../util/defineView.ts";
import { getWatchPids } from "./news.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { g } from "../util/index.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import { mayRevertTrades, planTradeRevert } from "../core/trade/revertTrade.ts";
import { planTransactionRevert } from "../core/player/revertTransaction.ts";
import { pressTidsOf } from "../util/pressConference.ts";
import { isCollegeEvent, isSchoolTid } from "../../common/college.ts";

// Whether God Mode can take this move back right now - the same test the
// revert itself runs, so the button and the action can never disagree.
const isRevertable = async (event: EventBBGM) => {
	if (event.type === "trade") {
		return !("error" in (await planTradeRevert(event)));
	}
	return !("error" in (await planTransactionRevert(event)));
};

const processInputs = (params: RouteParams<"transactions">) => {
	let season: number | "all";

	if (params.season && params.season !== "all") {
		season = validateSeason(params.season);
	} else if (params.season && params.season === "all") {
		season = "all";
	} else {
		season = g.get("season");
	}

	return {
		team: validateTeam(
			params.team,
			["all", "watch", "college", "college_watch"],
			g.get("collegeLevel"),
		),
		season,
		eventType: params.eventType ?? "all",
	};
};

export default defineView({
	id: "transactions",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.size >= 1 ||
			inputs.season !== prevInputs?.season ||
			inputs.team !== prevInputs?.team ||
			inputs.eventType !== prevInputs?.eventType
		) {
			const watchPids =
				inputs.team === "watch" || inputs.team === "college_watch"
					? await getWatchPids()
					: undefined;

			// A school's page, or every school's: the college level's moves
			// (common/college.ts isCollegeEvent), which no team's page lists.
			const college =
				inputs.team === "college" ||
				inputs.team === "college_watch" ||
				(typeof inputs.team === "number" && isSchoolTid(inputs.team));

			const filter = (event: EventBBGM) => {
				if (isCollegeEvent(event) !== college) {
					return false;
				}

				if (
					typeof inputs.team === "number" &&
					!event.tids?.includes(inputs.team)
				) {
					return false;
				}

				if (
					watchPids !== undefined &&
					!event.pids?.some((pid) => watchPids.has(pid))
				) {
					return false;
				}

				if (inputs.eventType === "all") {
					return (
						event.type === "reSigned" ||
						event.type === "release" ||
						event.type === "trade" ||
						event.type === "freeAgent" ||
						event.type === "draft" ||
						event.type === "contract" ||
						// (The college level's: a player into the transfer
						// portal or out of it with no school, a school's
						// conference move.)
						event.type === "collegePortal" ||
						event.type === "collegeRealign"
					);
				}

				return event.type === inputs.eventType;
			};

			const events = await idb.merged.events.getAll(
				inputs.season === "all" ? undefined : { season: inputs.season },
				{ filter },
			);

			events.reverse(); // Newest first

			const godMode = g.get("godMode");

			const events2 = [];
			for (const event of events) {
				events2.push({
					eid: event.eid,
					type: event.type,
					text: await formatEventText(event),
					pids: event.pids,
					tids: event.tids,
					season: event.season,
					date: event.date,
					score: event.score,
					revertable:
						(event.type === "trade" ? mayRevertTrades() : godMode) &&
						!college &&
						(await isRevertable(event)),
					// (Its press conferences - this team's, on a team's page.)
					pressTids: college
						? undefined
						: await pressTidsOf(
								event,
								typeof inputs.team === "number"
									? { tid: inputs.team }
									: undefined,
							),
				});
			}

			// The reaction under each move, when the feed is on and the season is
			// one the feed can rebuild.
			let social;
			if (
				g.get("socialFeed") &&
				!college &&
				typeof inputs.season === "number"
			) {
				social = await feedAboutLeagueEvents({
					textByEid: new Map(
						events2.map((event) => [
							event.eid,
							event.text.replaceAll(/<[^>]*>/g, ""),
						]),
					),
					season: inputs.season,
					eids: events2.map((event) => event.eid),
				});
			}

			return {
				events: events2,
				season: inputs.season,
				eventType: inputs.eventType,
				team: inputs.team,
				college,
				social,
			};
		}
	},
});
