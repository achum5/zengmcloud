import { brandVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { ScoreLine } from "./parts.tsx";
import { TopPerformers } from "../LeagueHub/HubRail.tsx";
import { HubTeamsContext } from "../LeagueHub/hubTeams.ts";
import { collegeHubTeams } from "../../views/DailySchedule.tsx";
import type { LinkPreviewDayCard } from "../../../common/linkPreview.ts";

// (The page's five, less two: a look, not the page.)
const PERFORMERS = 3;

// A NIGHT AT A GLANCE (a link's quick look, see LinkPreview): its date, then
// the page's own: its games a line each (the ones being played, the scores,
// the ones to come) and its Top performers beside them.
export const DayCard = ({ d }: { d: LinkPreviewDayCard }) => {
	const more = d.numGames - d.games.length;
	const performers = d.performers.slice(0, PERFORMERS);
	return (
		<HubTeamsContext.Provider
			value={
				d.schools ? collegeHubTeams(d.schools, d.userSchoolTid) : undefined
			}
		>
			<div className="lp-band lp-band-1" style={brandVars(undefined)}>
				<div className="lp-band-words">
					<div className="lp-kicker">
						{d.season} {d.playoffs ? "playoffs" : "season"} · Day {d.day}
					</div>
					<div className="lp-title">
						{d.date ? formatGameDate(d.date, "withYear") : `Day ${d.day}`}
					</div>
					<div className="lp-band-sub">
						{d.numGames === 0
							? "No games"
							: `${d.numGames} game${d.numGames === 1 ? "" : "s"}`}
					</div>
				</div>
			</div>
			{d.games.length > 0 ? (
				<div className="lp-page lp-rail lp-day">
					<div className="row">
						<div>
							<div className="lp-scores">
								{d.games.map((game, i) => (
									<ScoreLine key={game.gid ?? i} game={game} />
								))}
								{more > 0 ? (
									<div className="lp-scores-more">+{more} more</div>
								) : null}
							</div>
						</div>
						{performers.length > 0 ? (
							<div>
								<TopPerformers
									linked={false}
									performers={performers}
									season={d.season}
								/>
							</div>
						) : null}
					</div>
				</div>
			) : null}
		</HubTeamsContext.Provider>
	);
};
