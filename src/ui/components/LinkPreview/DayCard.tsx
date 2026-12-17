import { brandVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { ScoreLine } from "./parts.tsx";
import type { LinkPreviewDayCard } from "../../../common/linkPreview.ts";

// A NIGHT AT A GLANCE (a link's quick look, see LinkPreview): its date, then
// its games a line each - the ones being played, the scores, the ones to come.
export const DayCard = ({ d }: { d: LinkPreviewDayCard }) => {
	const more = d.numGames - d.games.length;
	return (
		<>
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
				<div className="lp-scores">
					{d.games.map((game, i) => (
						<ScoreLine key={game.gid ?? i} game={game} />
					))}
					{more > 0 ? <div className="lp-scores-more">+{more} more</div> : null}
				</div>
			) : null}
		</>
	);
};
