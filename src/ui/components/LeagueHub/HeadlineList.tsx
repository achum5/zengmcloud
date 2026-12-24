import { formatGameDate } from "../../../common/calendarDates.ts";
import { collegeTourneyUrlParts } from "../../../common/collegePlayoffSeries.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import { helpers } from "../../util/helpers.ts";
import { Logo } from "./GameCard.tsx";
import { boxUrl } from "./FrontPage.tsx";
import { RailCard } from "./HubRail.tsx";
import { useHubTeam } from "./hubTeams.ts";

// THE LEAGUE'S NEWS IN A LIST OF HEADLINES (headlinesOf.ts): the night's games
// have theirs on their cards (HubGame.tsx).

// The page a headline is about.
export const useNewsHref = (season: number) => {
	const teamOf = useHubTeam();
	return ({ link }: Pick<HubNews, "link">, college?: boolean) => {
		const team = (tid: number) => `${teamOf(tid)?.abbrev}_${tid}`;
		// (A page's college side.)
		const level: ["college"] | [] = college ? ["college"] : [];
		switch (link.type) {
			case "trade":
				return helpers.leagueUrl(["trade_summary", link.eid]);
			case "player":
				return helpers.leagueUrl(["player", link.pid]);
			case "game":
				return boxUrl(teamOf(link.tid)?.abbrev, link.tid, season, link.gid);
			case "team":
				return helpers.leagueUrl(["roster", team(link.tid), season]);
			case "awardRaces":
				return helpers.leagueUrl(["award_races", season, ...level]);
			case "standings":
				return helpers.leagueUrl(["standings", season, ...level]);
			case "playoffs":
				return helpers.leagueUrl(
					college
						? collegeTourneyUrlParts(season, link.page)
						: ["playoffs", season],
				);
			case "draft":
				return helpers.leagueUrl(["draft_history", season]);
			case "history":
				return helpers.leagueUrl(["history", season, ...level]);
			case "top25":
				return helpers.leagueUrl(["top_25"]);
			case "hallOfFame":
				return helpers.leagueUrl(["hall_of_fame", ...level]);
			case "leagueFinances":
				return helpers.leagueUrl(["league_finances", season]);
		}
	};
};

// (More than a line of the rest is its own page's.)
const SHORT = 52;

export const HeadlineList = ({
	items,
	season,
}: {
	items: HubNews[];
	season: number;
}) => {
	const teamOf = useHubTeam();
	const href = useNewsHref(season);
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
									{[
										item.detail && item.detail.length <= SHORT
											? item.detail
											: undefined,
										item.date
											? // (Never broken over two lines.)
												formatGameDate(item.date, "monthDay").replaceAll(
													" ",
													"\u00A0",
												)
											: undefined,
									]
										.filter(Boolean)
										.join(" · ")}
								</small>
							</span>
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};
