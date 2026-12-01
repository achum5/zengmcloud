import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { defineView, type ViewInput } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	cleanPlayerGear,
	cleanTeamGear,
	piecesOf,
} from "../../common/playerGear.ts";

const processInputs = (params: RouteParams<"editTeamGear">) => {
	const tid =
		typeof params.tid === "string" ? Number.parseInt(params.tid) : Number.NaN;
	if (Number.isNaN(tid) || tid < 0) {
		return {
			redirectUrl: helpers.leagueUrl(["manage_teams"]),
		};
	}
	return { tid };
};

// Data for the Team Gear page: the team, what it wears, the gear it has
// picked for everybody (see common/playerGear.ts TeamGear), and its players
// to show it on.
const editTeamGear = async (inputs: ViewInput<typeof processInputs>) => {
	const t = await idb.cache.teams.get(inputs.tid);
	if (!t || t.disabled) {
		return {
			redirectUrl: helpers.leagueUrl(["manage_teams"]),
		};
	}
	const players = (await idb.cache.players.indexGetAll("playersByTid", t.tid))
		.toSorted((a, b) => b.valueNoPot - a.valueNoPot)
		.map((p) => ({
			pid: p.pid,
			name: `${p.firstName} ${p.lastName}`,
			lastName: p.lastName,
			// (Gear of his own picked in Customize Player: it wins.)
			picked: piecesOf(cleanPlayerGear(p.gear)) !== undefined,
		}));

	return {
		tid: t.tid,
		abbrev: t.abbrev,
		region: t.region,
		name: t.name,
		colors: t.colors,
		jersey: t.jersey,
		jerseySkins: t.jerseySkins,
		gear: cleanTeamGear(t.gear),
		players,
		season: g.get("season"),
	};
};

export default defineView({
	id: "editTeamGear",
	processInputs,
	load: ({ inputs }) => editTeamGear(inputs),
});
