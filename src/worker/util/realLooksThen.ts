import { courtOf, stockCourt } from "../../common/stockCourts.ts";
import { firstRow, lookBefore } from "./looksBefore.ts";
import type { TeamGear } from "../../common/playerGear.ts";
import type {
	CourtStyle,
	JerseySkinIds,
	Team,
	TeamSeason,
} from "../../common/types.ts";

// THE LOOK A TEAM WORE IN A PAST SEASON, as its season rows keep it
// (realLooks: what Apply Team Info had it wear that season, or the look it
// ended a season in before its next one came - see newPhasePreseason): that
// season's own, or else the next later season's that has one, since a look
// is worn until it changes. Undefined: nothing kept from then on, so today's.
// A season before its first row is as that row has it (see looksBefore.ts).
// (`rows`: the team's season rows, any order.)
export const realLooksThen = (
	rows: readonly Pick<TeamSeason, "season" | "realLooks" | "looksBefore">[],
	season: number,
): TeamSeason["realLooks"] => {
	const before = lookBefore(firstRow(rows), season);
	if (before) {
		return before.jerseySkins ? { jerseySkins: before.jerseySkins } : {};
	}
	let best: Pick<TeamSeason, "season" | "realLooks"> | undefined;
	for (const row of rows) {
		if (
			row.realLooks &&
			row.season >= season &&
			(!best || row.season < best.season)
		) {
			best = row;
		}
	}
	return best?.realLooks;
};

// THE FLOOR, 3D UNIFORMS AND GEAR A TEAM HAS IN A SEASON: its own as it is
// now, or its stock floor (see stockCourts) - or, a past season Apply Team
// Info has the look of, as then. Its gear (Team Gear) is this season's alone:
// none was kept of it from before. (`rows`: the team's season rows; `row`,
// that season's. Any league's - an exhibition game's teams are from others.)
export const teamLookThen = ({
	team,
	row,
	rows,
	season,
	currentSeason,
}: {
	team: Team | undefined;
	row: Parameters<typeof stockCourt>[0] | undefined;
	rows: readonly Pick<TeamSeason, "season" | "realLooks">[];
	season: number;
	currentSeason: number;
}): { court?: CourtStyle; jerseySkins?: JerseySkinIds; gear?: TeamGear } => {
	const then =
		row && season < currentSeason ? realLooksThen(rows, season) : undefined;
	const court = then
		? (then.court ?? stockCourt(row!))
		: team
			? courtOf(team)
			: undefined;
	const jerseySkins = then?.jerseySkins ?? team?.jerseySkins;
	return {
		...(court ? { court } : {}),
		...(jerseySkins ? { jerseySkins } : {}),
		...(season === currentSeason && team?.gear ? { gear: team.gear } : {}),
	};
};
