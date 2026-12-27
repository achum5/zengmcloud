import type { LookBefore, TeamSeason } from "../../common/types.ts";

// THE LOOK A TEAM WORE IN A SEASON BEFORE THE LEAGUE BEGAN: a league made with
// real players has men with careers behind them (a Hall of Famer long retired,
// a veteran's first years), and no season rows for those years. The team's
// first row keeps what Team Info has of them (looksBefore, put there by
// realTeamInfoNow.ts putSeasonLooks). Undefined: a season it has a row for or
// after, or nothing known.
// (`first`: the team's first season row.)
export const lookBefore = (
	first: Pick<TeamSeason, "season" | "looksBefore"> | undefined,
	season: number,
): LookBefore | undefined =>
	first && season < first.season
		? first.looksBefore?.findLast((look) => look.season <= season)
		: undefined;

export const firstRow = <T extends { season: number }>(
	rows: readonly T[],
): T | undefined => {
	let first: T | undefined;
	for (const row of rows) {
		if (!first || row.season < first.season) {
			first = row;
		}
	}
	return first;
};
