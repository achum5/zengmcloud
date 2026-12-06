import type { RouteParams } from "../../ui/router/types.ts";
import { PHASE } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { defineView } from "../util/defineView.ts";
import { g, helpers } from "../util/index.ts";
import { TRADING_CARDS_SHOWN } from "../../common/tradingCardsShown.ts";
import { validateTeam } from "../util/processInputs.ts";
import { getSeasonCards } from "../util/tradingCards.ts";

// The Trading Cards page: one season's set, every player's card for it and
// its award cards, rarest first.

// The first season anyone in the league played - before the league began, in
// a league of real players. Read from the earliest-drafted players, once.
const firstSeasons = new Map<number, number>();
const firstCardSeason = async () => {
	const lid = g.get("lid");
	const known = firstSeasons.get(lid);
	if (known !== undefined) {
		return known;
	}
	let first: number | undefined;
	const index = idb.league
		.transaction("players")
		.store.index("draft.year, retiredYear");
	for await (const cursor of index.iterate()) {
		const row = cursor.value.stats.find((row) => !row.playoffs);
		if (row) {
			first = row.season;
			break;
		}
	}
	const season = Math.min(first ?? Infinity, g.get("startingSeason"));
	if (first !== undefined) {
		firstSeasons.set(lid, season);
	}
	return season;
};

// Before the regular season the new season has no cards yet: show the last
// one, if the league has one.
const lastCardSeason = async () =>
	g.get("phase") < PHASE.REGULAR_SEASON &&
	g.get("season") - 1 >= (await firstCardSeason())
		? g.get("season") - 1
		: g.get("season");

const processInputs = (params: RouteParams<"cardSet">) => {
	const season = Number.parseInt(params.season ?? "");
	return {
		team: validateTeam(params.team ?? "all", ["all"]),
		season: Number.isNaN(season) ? undefined : season,
	};
};

export default defineView({
	id: "cardSet",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (!TRADING_CARDS_SHOWN) {
			const returnValue = {
				redirectUrl: helpers.leagueUrl([]),
			};
			return returnValue;
		}
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameAttributes") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("playerMovement") ||
			inputs.season !== prevInputs?.season ||
			inputs.team !== prevInputs?.team
		) {
			const last = await lastCardSeason();
			const season = inputs.season ?? last;
			const cards = await getSeasonCards(
				season,
				inputs.team === "all" ? undefined : inputs.team,
			);
			const seasons: number[] = [];
			const first = await firstCardSeason();
			for (let s = last; s >= first; s--) {
				seasons.push(s);
			}
			return {
				cards,
				season,
				seasons,
				team: inputs.team,
			};
		}
	},
});
