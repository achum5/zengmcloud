import clsx from "clsx";
import type { CSSProperties, ReactNode } from "react";
import { formatGameDate } from "../../../common/calendarDates.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import { helpers } from "../../util/helpers.ts";
import type { FrontItem } from "./arrangeFront.ts";
import {
	bigNumbers,
	boxUrl,
	lastName,
	PicLogo,
	Picture,
	teamVars,
	useColorsOf,
} from "./FrontPage.tsx";
import { Logo, RankTag } from "./GameCard.tsx";
import { RailCard } from "./HubRail.tsx";
import { useHubTeam } from "./hubTeams.ts";

// THE TOP OF THE LEAGUE HUB, as a sports page's front: one story leading in
// its team's colors, up to three more with their pictures under it, and the rest
// of the league's news in a list of headlines beside them (the night's other
// games have theirs on their cards: HubGame.tsx). Every kind of item (a final, a
// trade, an injury) is told by the same three parts, whichever
// it lands in: its game or what it is, its headline, its man.

type Man = { pid: number; name: string; tid: number };

// --- The game a story is of --------------------------------------------------

const Side = ({
	tid,
	children,
	won,
	rank,
}: {
	tid: number;
	children: ReactNode;
	won?: boolean;
	rank?: number;
}) => {
	const team = useHubTeam()(tid);
	return (
		<span className={clsx("fp-score-side", { "fp-score-won": won })}>
			<Logo url={team?.imgURLSmall ?? team?.imgURL} size={16} />
			<span>
				<RankTag rank={rank} />
				{team?.abbrev}
			</span>
			{children}
		</span>
	);
};

const FinalLine = ({
	lastNight,
	story,
}: {
	lastNight?: boolean;
	story: HubStory;
}) => {
	const ot =
		story.overtimes === 0
			? ""
			: story.overtimes === 1
				? "OT"
				: `${story.overtimes}OT`;
	return (
		<div className="fp-story-score">
			{[story.away, story.home].map((t) => (
				<Side key={t.tid} tid={t.tid} won={story.winnerTid === t.tid}>
					<b>{t.pts}</b>
				</Side>
			))}
			{ot ? <span className="fp-score-ot">{ot}</span> : null}
			{lastNight ? <span>Last night</span> : null}
		</div>
	);
};

const KIND: Record<HubNews["kind"], string> = {
	trade: "Trade",
	signing: "Signing",
	injury: "Injury",
	race: "Award races",
	standings: "Standings",
	streak: "Streak",
};
const NewsLine = ({ news }: { news: HubNews }) => {
	const teamOf = useHubTeam();
	return (
		<div className="fp-story-score">
			{news.tids.map((tid) => (
				<Logo
					key={tid}
					url={teamOf(tid)?.imgURLSmall ?? teamOf(tid)?.imgURL}
					size={16}
				/>
			))}
			<span>{KIND[news.kind]}</span>
			{news.date ? <span>{formatGameDate(news.date, "monthDay")}</span> : null}
		</div>
	);
};

const GameLine = ({ item }: { item: FrontItem }) =>
	item.type === "story" ? (
		<FinalLine story={item.story} lastNight={item.lastNight} />
	) : (
		<NewsLine news={item.news} />
	);

// --- Its headline, and where it goes -----------------------------------------

const headlineOf = (item: FrontItem) =>
	item.type === "story" ? item.story.headline : item.news.headline;

const useHref = (season: number) => {
	const teamOf = useHubTeam();
	return (item: FrontItem) => {
		if (item.type === "story") {
			const { tid } = item.story.home;
			return boxUrl(teamOf(tid)?.abbrev, tid, season, item.story.gid);
		}
		const { link } = item.news;
		return helpers.leagueUrl(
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
};

const HeadlineLink = ({
	className,
	item,
	season,
}: {
	className: string;
	item: FrontItem;
	season: number;
}) => (
	<a className={className} href={useHref(season)(item)}>
		{headlineOf(item)}
	</a>
);

// --- Who it is about ---------------------------------------------------------

// His night, his averages, or the rest of the news.
const ManLine = ({ item }: { item: FrontItem }) => {
	if (item.type === "story") {
		const p = item.story.man;
		return p ? (
			<>
				{lastName(p.name)}{" "}
				{p.high ? (
					<>
						<b>{p.high.n}</b> {p.high.unit}, career high
					</>
				) : (
					bigNumbers(p)
						.slice(0, 3)
						.map(([n, label]) => `${n} ${label}`)
						.join(", ")
				)}
			</>
		) : null;
	}
	return item.news.detail ? <>{item.news.detail}</> : null;
};

// His whole face on his team's color, its logo faint behind.
const Face = ({
	man,
	season,
	tid,
}: {
	man: Man | undefined;
	season: number;
	tid: number;
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const url = teamOf(tid)?.imgURL;
	return (
		<span className="hub-pic-side" style={teamVars(colorsOf(tid))}>
			{man ? <PicLogo url={url} /> : null}
			<span className={man ? "hub-pic-man" : "hub-pic-logo"}>
				{man ? (
					<Picture pid={man.pid} season={season} tid={man.tid} />
				) : (
					<Logo url={url} size={72} />
				)}
			</span>
		</span>
	);
};

const sideOf = (item: FrontItem): { tid: number; man?: Man } => {
	if (item.type === "story") {
		const { man, winnerTid } = item.story;
		return { tid: man?.tid ?? winnerTid, man };
	}
	const { man, tids } = item.news;
	return { tid: man?.tid ?? tids[0]!, man };
};

const ItemPicture = ({ item, season }: { item: FrontItem; season: number }) => {
	const { man, tid } = sideOf(item);
	return (
		<div className="hub-pic" aria-hidden>
			<Face man={man} season={season} tid={tid} />
		</div>
	);
};

// --- The three places an item can land ---------------------------------------

// The first paragraph of a game's recap, plain.
export const firstParagraph = (note: string | undefined) =>
	(note ?? "")
		.split(/\n\s*\n|\n/)
		.map((line) => line.trim())
		.filter((line) => line !== "")
		.slice(1)
		.find((line) => !line.startsWith("#"))
		?.replaceAll(/\[([^\]]+)]\([^)]*\)/g, "$1")
		.replaceAll(/[*_]/g, "");

export const Lead = ({
	foot,
	item,
	note,
	season,
}: {
	// One of the night's games': its line, and what there is to do about it.
	foot?: ReactNode;
	item: FrontItem;
	// A final's own recap.
	note?: string;
	season: number;
}) => {
	const colorsOf = useColorsOf();
	const text =
		item.type === "story" ? firstParagraph(note ?? item.story.note) : undefined;
	return (
		<article
			className="hub-lead"
			style={teamVars(colorsOf(sideOf(item).tid)) as CSSProperties}
		>
			<div className="hub-lead-text">
				<GameLine item={item} />
				<h2 className="hub-lead-head">
					<HeadlineLink className="fp-stretch" item={item} season={season} />
				</h2>
				{text ? <p className="hub-lead-dek">{text}</p> : null}
				<div className="hub-lead-man">
					<ManLine item={item} />
				</div>
				{foot}
			</div>
			<ItemPicture item={item} season={season} />
		</article>
	);
};

export const Second = ({
	item,
	season,
}: {
	item: FrontItem;
	season: number;
}) => (
	<article className="hub-second">
		<ItemPicture item={item} season={season} />
		<div className="hub-second-text">
			<GameLine item={item} />
			<h3 className="hub-second-head">
				<HeadlineLink className="fp-stretch" item={item} season={season} />
			</h3>
			<div className="hub-second-man">
				<ManLine item={item} />
			</div>
		</div>
	</article>
);

// What a headline in the list has after it: its score, its tip, its date.
const Aside = ({ item }: { item: FrontItem }) => {
	const teamOf = useHubTeam();
	if (item.type === "story") {
		const { away, home, winnerTid } = item.story;
		const [w, l] = winnerTid === away.tid ? [away, home] : [home, away];
		return (
			<>
				{w.pts}-{l.pts} {teamOf(l.tid) ? `over ${teamOf(l.tid)!.abbrev}` : ""}
			</>
		);
	}
	const { date, detail, kind } = item.news;
	return kind === "injury" ? (
		<>{detail}</>
	) : date ? (
		<>{formatGameDate(date, "monthDay")}</>
	) : null;
};

const leadTid = (item: FrontItem) =>
	item.type === "story" ? item.story.winnerTid : item.news.tids[0]!;

export const HeadlineList = ({
	items,
	season,
}: {
	items: FrontItem[];
	season: number;
}) => {
	const teamOf = useHubTeam();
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
					const team = teamOf(leadTid(item));
					return (
						<li key={item.key} className="hub-headline">
							<Logo url={team?.imgURLSmall ?? team?.imgURL} size={20} />
							<span>
								<HeadlineLink
									className="hub-headline-link"
									item={item}
									season={season}
								/>
								<small>
									<Aside item={item} />
								</small>
							</span>
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};
