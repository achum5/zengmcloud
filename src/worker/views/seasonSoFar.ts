import type { RouteParams } from "../../ui/router/types.ts";
import { player, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { defineView } from "../util/defineView.ts";
import { g, toUI } from "../util/index.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { getSeasonSoFar, type SeasonSoFar } from "../util/seasonSoFar.ts";

// IN A LONG SIM every day played asks for the page again, and the sim waits for
// it. It takes at most this share of the time: a day too soon after the last
// one shown is left for a moment later, when one update shows all there is.
const SHARE = 5;
let last = { at: -Infinity, took: 0 };
let later: ReturnType<typeof setTimeout> | undefined;
const tooSoon = () => {
	const wait = last.at + SHARE * last.took - performance.now();
	if (wait <= 0) {
		return false;
	}
	later ??= setTimeout(() => {
		later = undefined;
		void toUI("realtimeUpdate", [["gameSim"]]);
	}, wait);
	return true;
};

// Everybody in its tables, as every table of players shows them.
const getPlayers = async (x: SeasonSoFar) => {
	const pids = [
		...x.races.flatMap((race) => race.men),
		...x.breakouts,
		...x.declines,
		...x.rookies,
		...x.bestGames,
		...x.absences,
	].map((p) => p.pid);
	const players = await player.formatAll(
		await idb.merged.players.getAll({ pids: [...new Set(pids)] }),
		{
			attrs: [
				"pid",
				"firstName",
				"lastName",
				"age",
				"draft",
				"hof",
				"injury",
				"watch",
			],
			ratings: ["pos", "skills"],
			stats: ["jerseyNumber"],
			season: x.season,
			fuzz: true,
			showNoStats: true,
			showRookies: true,
		},
	);
	return addFirstNameShort(players);
};

export default defineView({
	id: "seasonSoFar",
	processInputs: (params: RouteParams<"seasonSoFar">) =>
		validateSeasonOnly(params),
	load: async ({ inputs, prevInputs, updateEvents }) => {
		const { season } = inputs;
		const current = season === g.get("season");
		const asked = updateEvents.has("firstRun") || season !== prevInputs?.season;
		const changed =
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("liveGames");
		if (
			asked ||
			changed ||
			// (A season gone by has no more games.)
			(current && updateEvents.has("gameSim") && !tooSoon())
		) {
			const began = performance.now();
			const teams = (
				await team.getFormattedAll({
					seasonAttrs: [
						"abbrev",
						"colors",
						"jersey",
						"imgURL",
						"imgURLSmall",
						"name",
						"region",
					],
					season,
					addDummySeason: true,
				})
			).map((t) => t.seasonAttrs);
			// (Nothing that gives away a game still being played live.)
			const soFar = await getSeasonSoFar({
				season,
				gate: current ? await getLiveGate() : undefined,
				liveShown: current ? await getLiveShown() : undefined,
			});
			const players = await getPlayers(soFar);
			last = { at: performance.now(), took: performance.now() - began };
			return { ...soFar, players, teams };
		}
	},
});
