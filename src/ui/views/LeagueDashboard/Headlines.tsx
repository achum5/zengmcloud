import { m, AnimatePresence } from "framer-motion";
import {
	HubTeamsContext,
	hubTeamsOf,
} from "../../components/LeagueHub/hubTeams.ts";
import { NewsCard } from "../../components/NewsCard.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import type { View } from "../../../common/types.ts";
import { memo, useEffect, useMemo, useRef, useState } from "react";

// Inlined from https://github.com/uidotdev/usehooks/blob/dfa6623fcc2dcad3b466def4e0495b3f38af962b/index.js#L1241C1-L1262C2 cause it seems silly to depend on that whole package for this one little function. But then I noticed a couple bug and sent a PR https://github.com/uidotdev/usehooks/pull/302
const useThrottle = <T extends unknown>(value: T, interval: number): T => {
	const [throttledValue, setThrottledValue] = useState(value);
	const lastUpdated = useRef(0);

	useEffect(() => {
		const now = Date.now();
		const sinceLastUpdate = now - lastUpdated.current;

		if (sinceLastUpdate >= interval) {
			lastUpdated.current = now;
			setThrottledValue(value);
		} else {
			const id = setTimeout(() => {
				lastUpdated.current = Date.now();
				setThrottledValue(value);
			}, interval - sinceLastUpdate);

			return () => clearTimeout(id);
		}
	}, [value, interval]);

	return throttledValue;
};

type HeadlinesProps = Pick<
	View<"leagueDashboard">,
	"headlines" | "newsAt" | "teams"
> & {
	college?: boolean;
	href?: string;

	// Team whose news is highlighted
	tid: number;
};

const Headlines = ({
	college,
	headlines,
	href = helpers.leagueUrl(["news"]),
	newsAt,
	teams,
	tid,
}: HeadlinesProps) => {
	// The view's own to start with, then the latest as the league moves on.
	const [latest, setLatest] = useState(headlines);
	const at = useThrottle(newsAt, 2000);
	const loadedAt = useRef(at);
	useEffect(() => {
		if (loadedAt.current === at) {
			return;
		}
		loadedAt.current = at;
		let live = true;
		const load = async () => {
			const got = await toWorker("main", "getLatestHeadlines", {
				college: !!college,
				userTid: tid,
			});
			if (live) {
				setLatest(got);
			}
		};
		void load();
		return () => {
			live = false;
		};
	}, [at, college, tid]);
	const hubTeams = useMemo(() => hubTeamsOf(teams, tid), [teams, tid]);

	return (
		<HubTeamsContext.Provider value={hubTeams}>
			<h2 className="mt-3 mb-2">League Headlines</h2>
			<div className="news-cards mb-2">
				<AnimatePresence initial={false}>
					{latest?.map((story) => (
						<m.div
							key={`${story.season}-${story.key}`}
							layout
							initial={{ opacity: 0, scale: 0.5 }}
							animate={{ opacity: 1, scale: 1 }}
							transition={{ duration: 0.4, type: "tween" }}
							exit={{ transition: { duration: 0 } }}
						>
							<NewsCard
								college={college}
								season={story.season}
								story={story}
								when={
									story.date
										? formatGameDate(story.date, "monthDay")
										: undefined
								}
							/>
						</m.div>
					))}
				</AnimatePresence>
			</div>
			<a className="me-3" href={href}>
				» News Feed
			</a>
			{college || __SPORT !== "basketball" ? null : (
				<a href={helpers.leagueUrl(["season_so_far"])}>» Season So Far</a>
			)}
		</HubTeamsContext.Provider>
	);
};

// (Only when there may be news: not at every update of the dashboard, each a
// new copy of its props from the worker.)
export default memo(
	Headlines,
	(prev: HeadlinesProps, next: HeadlinesProps) =>
		prev.newsAt === next.newsAt &&
		prev.college === next.college &&
		prev.tid === next.tid &&
		prev.href === next.href,
);
