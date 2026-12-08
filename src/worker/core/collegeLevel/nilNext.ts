import type { Player } from "../../../common/types.ts";
import g from "../../util/g.ts";

// The NIL (thousands) a school's player is down for next season, if it's
// settled: a signee's, a returner the coach has paid on the Stay or Leave
// screen, or, once that screen has closed, his deal for next season. A
// player in the transfer portal has nothing settled. (A leaf file: the pro
// team reads use it, team/getContracts.ts.)
export const nextSeasonNil = (
	p: Pick<Player, "school" | "stay" | "recruit">,
	season: number = g.get("season"),
) => {
	const ps = p.school;
	if (!ps || p.recruit) {
		return undefined;
	}
	if (ps.year0 > season + 1) {
		// (Committed for the season after: nothing next season.)
		return undefined;
	}
	if (ps.year0 > season) {
		return ps.nil ?? 0;
	}
	if (g.get("collegeStayOpen") !== undefined) {
		return p.stay?.answer === "yes" ? (p.stay.offer ?? p.stay.ask) : undefined;
	}
	if (g.get("collegePortalRound") !== undefined) {
		return ps.nil ?? 0;
	}
	return undefined;
};
