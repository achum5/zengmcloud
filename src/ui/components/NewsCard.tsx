import clsx from "clsx";
import { useState } from "react";
import type { NewsItem } from "../../worker/views/news.ts";
import type { AccountPicture } from "../../common/socialMetrics.ts";
import { SocialThread, type TeamLike } from "../views/SocialPost.tsx";
import {
	PicLogo,
	Picture,
	teamVars,
	useColorsOf,
} from "./LeagueHub/FrontPage.tsx";
import { Logo } from "./LeagueHub/GameCard.tsx";
import { useNewsHref } from "./LeagueHub/HeadlineList.tsx";
import { useHubTeam, useHubUserTid } from "./LeagueHub/hubTeams.ts";
import { shortStory } from "./LeagueHub/storyParts.ts";
import { Modal } from "./Modal.tsx";
import { PressButton } from "./PressButton.tsx";

// A STORY OF THE NEWS FEED (worker/util/newsFeed.ts): who it is about on his
// team's color, its headline, and a line or two of the rest. Every one the
// same size, whatever it is.

export type NewsSocial = {
	posts: any[];
	pictures: Record<string, AccountPicture | undefined>;
	teamByTid: Map<number, TeamLike>;
};

// What the league's accounts said about it.
const Posts = ({ posts, pictures, teamByTid }: NewsSocial) => {
	const [show, setShow] = useState(false);
	return (
		<>
			<button
				type="button"
				className="news-card-posts"
				onClick={() => setShow(true)}
			>
				{posts.length} {posts.length === 1 ? "post" : "posts"}
			</button>
			{show ? (
				<Modal centered show onHide={() => setShow(false)}>
					<Modal.Header closeButton />
					<Modal.Body>
						{posts.map((post) => (
							<SocialThread
								key={post.id}
								compact
								pictures={pictures}
								post={post}
								teamByTid={teamByTid}
							/>
						))}
					</Modal.Body>
				</Modal>
			) : null}
		</>
	);
};

const Score = ({ game }: { game: NonNullable<NewsItem["game"]> }) => {
	const teamOf = useHubTeam();
	const [winner, loser] =
		game.home.pts >= game.away.pts
			? [game.home, game.away]
			: [game.away, game.home];
	return (
		<span className="news-card-score">
			{teamOf(winner.tid)?.abbrev} {winner.pts}, {teamOf(loser.tid)?.abbrev}{" "}
			{loser.pts}
			{game.overtimes > 0
				? ` ${game.overtimes > 1 ? game.overtimes : ""}OT`
				: null}
		</span>
	);
};

// A headline of three lines in a card, one line under it.
const LONG = 62;

export const NewsCard = ({
	college,
	season,
	social,
	story,
	when,
}: {
	college?: boolean;
	season: number;
	social?: NewsSocial;
	story: NewsItem;
	// The day it's from, off the News Feed's own days.
	when?: string;
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const userTid = useHubUserTid();
	const href = useNewsHref(season)(story, college);
	const { man } = story;
	const tid = man && man.tid >= 0 ? man.tid : story.tids[0];
	const team = tid === undefined ? undefined : teamOf(tid);
	const logo = team?.imgURL ?? team?.imgURLSmall;
	const detail = story.note ? shortStory(story.note) : story.detail;
	return (
		<article
			className={clsx("news-card", {
				"news-card-own": userTid !== undefined && story.tids.includes(userTid),
				"news-card-long": story.headline.length > LONG,
			})}
		>
			<a
				className="news-card-pic"
				href={href}
				style={teamVars(tid === undefined ? undefined : colorsOf(tid))}
				aria-hidden
				tabIndex={-1}
			>
				{man ? (
					<>
						<PicLogo url={logo} />
						<span className="hub-pic-man">
							<Picture
								lazy
								pid={man.pid}
								season={season}
								tid={man.tid >= 0 ? man.tid : undefined}
							/>
						</span>
					</>
				) : logo ? (
					<Logo url={logo} size={52} />
				) : (
					<b>{team?.abbrev}</b>
				)}
			</a>
			<div className="news-card-words">
				<a className="news-card-head" href={href}>
					{story.headline}
				</a>
				<p>
					{when ? <span className="news-card-when">{when}</span> : null}
					{story.game ? <Score game={story.game} /> : null}
					{detail}
				</p>
			</div>
			{story.pressTids || social ? (
				<div className="news-card-acts">
					{story.pressTids && story.eid !== undefined ? (
						<PressButton eid={story.eid} tids={story.pressTids} className="" />
					) : null}
					{social ? <Posts {...social} /> : null}
				</div>
			) : null}
		</article>
	);
};
