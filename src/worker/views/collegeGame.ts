import { collegeDayDate } from "../../common/college.ts";
import { decodeBoxTeam } from "../../common/collegeBox.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { defineView } from "../util/defineView.ts";
import { getCollegeGame } from "../core/collegeLevel/read.ts";
import { schoolPageData } from "./collegeShared.ts";

// A college game's box score.

const processInputs = (params: RouteParams<"collegeGame">) => {
	const gid = Number.parseInt(String(params.gid ?? ""));
	return { gid: Number.isNaN(gid) ? -1 : gid };
};

export default defineView({
	id: "collegeGame",
	processInputs,
	load: async ({ inputs: { gid }, updateEvents, prevInputs }) => {
		if (!updateEvents.has("firstRun") && gid === prevInputs?.gid) {
			return;
		}
		const game = await getCollegeGame(gid);
		if (!game) {
			return { game: undefined };
		}
		const { schools, confs, ranks } = await schoolPageData(game.season);
		const teams = game.teams.map((t) => {
			const s = schools.get(t.sid);
			const decoded = decodeBoxTeam(t);
			return {
				...decoded,
				pts: t.pts,
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				name: s?.name ?? "",
				colors: s?.colors,
				conf: confs.get(s?.cid ?? -1)?.abbrev ?? "",
				rank: ranks.get(t.sid),
				players: decoded.players ?? [],
			};
		});
		return {
			game: {
				gid: game.gid,
				season: game.season,
				date: collegeDayDate(game.season, game.day),
				kind: game.kind,
				neutralSite: !!game.neutralSite,
				overtimes: game.overtimes,
				// Home first.
				teams,
			},
		};
	},
});
