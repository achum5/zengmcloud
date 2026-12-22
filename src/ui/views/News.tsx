import clsx from "clsx";
import { useEffect, useMemo, useRef, useState } from "react";
import { formatGameDate } from "../../common/calendarDates.ts";
import { schoolTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { NEWS_FILTERS } from "../../common/newsFilters.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { View } from "../../common/types.ts";
import {
	HubTeamsContext,
	hubTeamsOf,
} from "../components/LeagueHub/hubTeams.ts";
import { NewsCard } from "../components/NewsCard.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";

type Page = Pick<View<"news">, "days" | "next" | "social">;
type Day = Page["days"][number];

// A day's biggest stories; the rest a tap away.
const SHOWN = 6;
const SHOWN_BETWEEN_SEASONS = 12;

const partName = (phase: number, season: number) =>
	phase === PHASE.PRESEASON
		? "Preseason"
		: phase === PHASE.DRAFT_LOTTERY
			? "After the season"
			: phase === PHASE.DRAFT
				? `${season} draft`
				: phase === PHASE.RESIGN_PLAYERS
					? "Re-signings"
					: "Free agency";

const dayName = (day: Day, season: number) =>
	day.date !== undefined
		? formatGameDate(day.date, "short")
		: day.day !== undefined
			? `${bySport({ default: "Day", football: "Week" })} ${day.day}`
			: partName(day.phase!, season);

const DayNews = ({
	college,
	day,
	season,
	socials,
}: {
	college: boolean;
	day: Day;
	season: number;
	socials: NonNullable<Page["social"]>[];
}) => {
	const [all, setAll] = useState(false);
	const most = day.phase === undefined ? SHOWN : SHOWN_BETWEEN_SEASONS;
	// (Never a button for only one more.)
	const some = !all && day.stories.length > most + 1;
	return (
		<section
			className={clsx("news-day", {
				"news-day-one": day.stories.length === 1,
				"news-day-two": day.stories.length === 2,
			})}
		>
			<h2>{dayName(day, season)}</h2>
			<div className="news-cards">
				{(some ? day.stories.slice(0, most) : day.stories).map((story) => {
					const social =
						story.eid === undefined
							? undefined
							: socials.find((x) => x.postsByEid[story.eid!]?.length);
					return (
						<NewsCard
							key={story.key}
							college={college}
							season={season}
							story={story}
							social={
								social
									? {
											posts: social.postsByEid[story.eid!]!,
											pictures: social.pictures,
											teamByTid: new Map(social.teams.map((t) => [t.tid, t])),
										}
									: undefined
							}
						/>
					);
				})}
			</div>
			{some ? (
				<button
					type="button"
					className="btn btn-link news-more"
					onClick={() => setAll(true)}
				>
					{day.stories.length - most} more
				</button>
			) : null}
		</section>
	);
};

const News = ({
	college,
	days,
	filter,
	next,
	season,
	social,
	team,
	teams,
}: View<"news">) => {
	useTitleBar({
		title: "News Feed",
		dropdown: {
			fields: [
				{
					key: "team",
					options: { type: "teams", all: true, watch: true },
					value: team,
				},
				{ key: "season", options: { type: "seasons" }, value: season },
			],
			params: { level: filter },
			view: "news",
		},
	});
	const { schoolSid, userTid } = useLocal(["schoolSid", "userTid"]);

	// The days before these, a page at a time. (A new day played, and they
	// start over from it.)
	const [earlier, setEarlier] = useState<{ after: unknown; pages: Page[] }>({
		after: undefined,
		pages: [],
	});
	const [loading, setLoading] = useState(false);
	const start = `${team}|${season}|${filter}|${next}`;
	const pages: Page[] = [
		{ days, next, social },
		...(earlier.after === start ? earlier.pages : []),
	];
	const before = pages.at(-1)!.next;
	useEffect(() => {
		setLoading(false);
	}, [start]);

	// (As they were that season; a school's by its tid.)
	const yourTid = !college
		? userTid
		: schoolSid === undefined
			? undefined
			: schoolTid(schoolSid);
	const hubTeams = useMemo(() => hubTeamsOf(teams, yourTid), [teams, yourTid]);

	// (The one picked in sight, on a phone's row of them.)
	const filters = useRef<HTMLElement>(null);
	useEffect(() => {
		const row = filters.current;
		const picked = row?.querySelector<HTMLElement>(".active");
		if (row && picked) {
			row.scrollLeft =
				picked.offsetLeft - (row.clientWidth - picked.clientWidth) / 2;
		}
	}, [filter]);

	const abbrev =
		typeof team === "number" ? `${hubTeams.teams[team]?.abbrev}_${team}` : team;
	const shown = pages.flatMap((page) => page.days);
	return (
		<HubTeamsContext.Provider value={hubTeams}>
			<nav className="news-filters" ref={filters}>
				{NEWS_FILTERS.filter((x) => !college || x.key !== "rumors").map((x) => (
					<a
						key={x.key}
						className={clsx("news-filter", { active: x.key === filter })}
						aria-current={x.key === filter ? "page" : undefined}
						href={helpers.leagueUrl(["news", abbrev, season, x.key])}
					>
						{x.label}
					</a>
				))}
			</nav>
			{shown.length === 0 ? <p>No news yet.</p> : null}
			<div className="news-days">
				{shown.map((day) => (
					<DayNews
						key={day.key}
						college={college}
						day={day}
						season={season}
						socials={pages.flatMap((page) => page.social ?? [])}
					/>
				))}
			</div>
			{before !== undefined ? (
				<button
					type="button"
					className="btn btn-secondary news-earlier"
					disabled={loading}
					onClick={async () => {
						setLoading(true);
						const page = await toWorker("main", "getEarlierNews", {
							before,
							filter,
							season,
							team,
						});
						setEarlier((prev) => ({
							after: start,
							pages: [...(prev.after === start ? prev.pages : []), page],
						}));
						setLoading(false);
					}}
				>
					Earlier
				</button>
			) : null}
		</HubTeamsContext.Provider>
	);
};

export default News;
