import { formatGameDate } from "../../../common/calendarDates.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import { helpers } from "../../util/helpers.ts";
import { Logo } from "./GameCard.tsx";
import { RailCard } from "./HubRail.tsx";
import { useHubTeam } from "./hubTeams.ts";

// THE LEAGUE'S NEWS IN A LIST OF HEADLINES (headlinesOf.ts): the night's games
// have theirs on their cards (HubGame.tsx).

const useHref = (season: number) => {
	const teamOf = useHubTeam();
	return ({ link }: HubNews) =>
		helpers.leagueUrl(
			link.type === "trade"
				? ["trade_summary", link.eid]
				: link.type === "player"
					? ["player", link.pid]
					: link.type === "awardRaces"
						? ["award_races", season]
						: link.type === "standings"
							? ["standings", season]
							: ["roster", `${teamOf(link.tid)?.abbrev}_${link.tid}`, season],
		);
};

export const HeadlineList = ({
	items,
	season,
}: {
	items: HubNews[];
	season: number;
}) => {
	const teamOf = useHubTeam();
	const href = useHref(season);
	if (items.length === 0) {
		return null;
	}
	return (
		<RailCard
			title="Headlines"
			more={{ href: helpers.leagueUrl(["news"]), text: "News feed" }}
		>
			<ul className="lh-list">
				{items.map((item) => {
					const team = teamOf(item.tids[0]!);
					return (
						<li key={item.key} className="hub-headline">
							<Logo url={team?.imgURLSmall ?? team?.imgURL} size={20} />
							<span>
								<a className="hub-headline-link" href={href(item)}>
									{item.headline}
								</a>
								<small>
									{item.kind === "injury"
										? item.detail
										: item.date
											? formatGameDate(item.date, "monthDay")
											: null}
								</small>
							</span>
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};
