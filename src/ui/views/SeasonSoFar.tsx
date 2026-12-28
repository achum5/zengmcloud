import clsx from "clsx";
import { type ReactNode, useMemo } from "react";
import { formatGameDate } from "../../common/calendarDates.ts";
import type { View } from "../../common/types.ts";
import {
	Picture,
	teamVars,
	useColorsOf,
} from "../components/LeagueHub/FrontPage.tsx";
import { Logo } from "../components/LeagueHub/GameCard.tsx";
import { useNewsHref } from "../components/LeagueHub/HeadlineList.tsx";
import {
	HubTeamsContext,
	hubTeamsOf,
	useHubTeam,
	useHubUserTid,
} from "../components/LeagueHub/hubTeams.ts";
import { shortStory } from "../components/LeagueHub/storyParts.ts";
import { NewsCard } from "../components/NewsCard.tsx";
import { SeasonReviewButton } from "../components/SeasonReview.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";

// THE SEASON SO FAR (worker/util/seasonSoFar.ts): the year in a few sentences,
// its biggest stories, who and what made it, and how it went month by month.

type Props = View<"seasonSoFar">;
type Story = Props["top"][number];
type Man = Props["rookies"][number];
type Moved = Props["breakouts"][number];
type Team = Props["surprises"][number];

const MONTHS = [
	"January",
	"February",
	"March",
	"April",
	"May",
	"June",
	"July",
	"August",
	"September",
	"October",
	"November",
	"December",
];

const dayOf = ({ date, day }: Pick<Story, "date" | "day">) =>
	date !== undefined
		? // (Never broken over two lines.)
			formatGameDate(date, "monthDay").replaceAll(" ", "\u00A0")
		: day !== undefined
			? `Day\u00A0${day}`
			: undefined;

// (Without a closing period: what follows it brings its own.)
const sinceOf = ({ since }: Story) =>
	since ? `${since.name} ${since.won}\u2011${since.lost} since` : undefined;
const noStop = (text: string | undefined) => text?.replace(/\.$/, "");

const Words = ({ season, words }: Pick<Props, "season" | "words">) => {
	const href = useNewsHref(season);
	return (
		<div className="sofar-words">
			{words.map((bits, i) => (
				<p key={i}>
					{bits.map((bit, j) =>
						typeof bit === "string" ? (
							bit
						) : (
							<a key={j} href={href(bit)}>
								{bit.text}
							</a>
						),
					)}
				</p>
			))}
		</div>
	);
};

const List = ({ children, title }: { children: ReactNode; title: string }) => (
	<section className="sofar-list">
		<h2>{title}</h2>
		{children}
	</section>
);

// Whose row it is: his face on his team's color, or a team's logo.
const Who = ({
	children,
	href,
	name,
	pid,
	season,
	tid,
}: {
	children?: ReactNode;
	href: string;
	name: string;
	pid?: number;
	season: number;
	tid: number;
}) => {
	const team = useHubTeam()(tid);
	const colorsOf = useColorsOf();
	return (
		<td className="sofar-who">
			<div>
				{pid === undefined ? (
					<span className="sofar-pic">
						<Logo url={team?.imgURL ?? team?.imgURLSmall} size={30} />
					</span>
				) : (
					<span className="sofar-pic" style={teamVars(colorsOf(tid))}>
						<Picture lazy pid={pid} season={season} tid={tid} />
					</span>
				)}
				<span className="sofar-name">
					<a href={href}>{name}</a>
					{children ? <small>{children}</small> : null}
				</span>
			</div>
		</td>
	);
};

const Rows = <T,>({
	cells,
	heads,
	keyOf,
	list,
	tidOf,
}: {
	cells: (x: T) => ReactNode;
	heads: string[];
	keyOf: (x: T) => string | number;
	list: T[];
	tidOf: (x: T) => number;
}) => {
	const userTid = useHubUserTid();
	return (
		<table className="table table-sm sofar-table">
			{heads.length > 0 ? (
				<thead>
					<tr>
						<th />
						{heads.map((head) => (
							<th key={head} className="sofar-num">
								{head}
							</th>
						))}
					</tr>
				</thead>
			) : null}
			<tbody>
				{list.map((x) => (
					<tr
						key={keyOf(x)}
						className={clsx({ "table-info": tidOf(x) === userTid })}
					>
						{cells(x)}
					</tr>
				))}
			</tbody>
		</table>
	);
};

const STATS = [
	["pts", "PTS"],
	["reb", "REB"],
	["ast", "AST"],
] as const;
const STAT_HEADS = STATS.map(([, head]) => head);
const byPid = (p: { pid: number }) => p.pid;
const byTid = (t: { tid: number }) => t.tid;
const playerUrl = (pid: number) => helpers.leagueUrl(["player", pid]);

const MovedMen = ({
	men,
	season,
	title,
}: {
	men: Moved[];
	season: number;
	title: string;
}) => {
	const teamOf = useHubTeam();
	return men.length === 0 ? null : (
		<List title={title}>
			<Rows
				heads={STAT_HEADS}
				keyOf={byPid}
				list={men}
				tidOf={byTid}
				cells={(p) => (
					<>
						<Who
							href={playerUrl(p.pid)}
							name={p.name}
							pid={p.pid}
							season={season}
							tid={p.tid}
						>
							{[teamOf(p.tid)?.abbrev, p.why].filter(Boolean).join(" · ")}
						</Who>
						{STATS.map(([stat]) => {
							const by = p[stat] - p.was[stat];
							return (
								<td key={stat} className="sofar-num">
									{p[stat].toFixed(1)}
									<small
										className={clsx({
											"text-success": by >= 0.05,
											"text-danger": by <= -0.05,
										})}
										title={`${p.was[stat].toFixed(1)} last season`}
									>
										{by > 0 ? "+" : ""}
										{by.toFixed(1)}
									</small>
								</td>
							);
						})}
					</>
				)}
			/>
		</List>
	);
};

const StatMen = ({
	men,
	season,
	title,
}: {
	men: Man[];
	season: number;
	title: string;
}) => {
	const teamOf = useHubTeam();
	return men.length === 0 ? null : (
		<List title={title}>
			<Rows
				heads={STAT_HEADS}
				keyOf={byPid}
				list={men}
				tidOf={byTid}
				cells={(p) => (
					<>
						<Who
							href={playerUrl(p.pid)}
							name={p.name}
							pid={p.pid}
							season={season}
							tid={p.tid}
						>
							{[
								teamOf(p.tid)?.abbrev,
								p.pick === undefined ? undefined : `No. ${p.pick} pick`,
							]
								.filter(Boolean)
								.join(" · ")}
						</Who>
						{STATS.map(([stat]) => (
							<td key={stat} className="sofar-num">
								{p[stat].toFixed(1)}
							</td>
						))}
					</>
				)}
			/>
		</List>
	);
};

const Teams = ({
	over,
	season,
	teams,
	title,
}: {
	over: boolean;
	season: number;
	teams: Team[];
	title: string;
}) => {
	const teamOf = useHubTeam();
	if (teams.length === 0) {
		return null;
	}
	const line = teams.some((t) => t.picked !== undefined);
	return (
		<List title={title}>
			<Rows
				heads={["W-L", ...(over ? [] : ["Pace"]), ...(line ? ["Picked"] : [])]}
				keyOf={byTid}
				list={teams}
				tidOf={byTid}
				cells={(t) => (
					<>
						<Who
							href={helpers.leagueUrl([
								"roster",
								`${teamOf(t.tid)?.abbrev}_${t.tid}`,
								season,
							])}
							name={t.name}
							season={season}
							tid={t.tid}
						>
							{t.last === undefined ? null : `${t.last} last season`}
						</Who>
						<td className="sofar-num">
							{t.won}-{t.lost}
						</td>
						{over ? null : <td className="sofar-num">{t.pace}</td>}
						{line ? (
							<td className="sofar-num">
								{t.picked === undefined ? null : Math.round(t.picked)}
							</td>
						) : null}
					</>
				)}
			/>
		</List>
	);
};

const Races = ({
	awardsGiven,
	races,
	season,
}: Pick<Props, "awardsGiven" | "races" | "season">) => {
	const teamOf = useHubTeam();
	const list = races.flatMap(({ key, men, name }) =>
		men.map((p, i) => ({ ...p, key, first: i === 0, race: name })),
	);
	return list.length === 0 ? null : (
		<List title={awardsGiven ? "Awards" : "Award Races"}>
			<Rows
				heads={STAT_HEADS}
				keyOf={(p) => `${p.key}${p.pid}`}
				list={list}
				tidOf={byTid}
				cells={(p) => (
					<>
						<Who
							href={playerUrl(p.pid)}
							name={p.name}
							pid={p.pid}
							season={season}
							tid={p.tid}
						>
							{p.first ? (
								<b>{p.race.replace("Most Valuable Player", "MVP")}</b>
							) : null}
							{p.first ? " · " : null}
							{teamOf(p.tid)?.abbrev}
						</Who>
						{STATS.map(([stat]) => (
							<td key={stat} className="sofar-num">
								{p[stat].toFixed(1)}
							</td>
						))}
					</>
				)}
			/>
		</List>
	);
};

const groupName = (group: Props["timeline"][number], season: number) =>
	group.month !== undefined
		? MONTHS[Number(group.month.slice(5)) - 1]!
		: group.days
			? `Days ${group.days[0]} to ${group.days[1]}`
			: group.part === "summer"
				? `Summer of ${season - 1}`
				: group.part === "preseason"
					? "Preseason"
					: "After the season";

const Month = ({
	group,
	season,
}: {
	group: Props["timeline"][number];
	season: number;
}) => {
	const teamOf = useHubTeam();
	// (Its links are to the season it's from.)
	const href = useNewsHref(group.part === "summer" ? season - 1 : season);
	return (
		<List title={groupName(group, season)}>
			<ul className="lh-list">
				{group.stories.map((story) => {
					const team = teamOf(story.tids[0] ?? -1);
					const logo = team?.imgURLSmall ?? team?.imgURL;
					return (
						<li key={story.key} className="hub-headline">
							{logo ? <Logo url={logo} size={20} /> : <span />}
							<span>
								<a className="hub-headline-link" href={href(story)}>
									{story.headline}
								</a>
								<small>
									{[
										group.part ? undefined : dayOf(story),
										story.note
											? shortStory(story.note, 60)
											: story.since
												? noStop(story.detail)
												: story.detail,
										sinceOf(story),
									]
										.filter(Boolean)
										.join(" · ")}
								</small>
							</span>
						</li>
					);
				})}
			</ul>
		</List>
	);
};

const Page = (props: Props) => {
	const { absences, bestGames, moves, over, season, timeline, top } = props;
	const teamOf = useHubTeam();
	const href = useNewsHref(season);
	if (timeline.length === 0) {
		return <p>Nothing has happened yet.</p>;
	}
	return (
		<div className="sofar">
			<div className="sofar-open">
				<Words season={season} words={props.words} />
				<Races {...props} />
			</div>
			{top.length > 0 ? (
				<section>
					<h2>Top Stories</h2>
					<ol className="sofar-top">
						{top.map((story, i) => (
							<li key={story.key}>
								<span
									className={clsx("sofar-rank", { "sofar-new": story.fresh })}
									title={story.fresh ? "New" : undefined}
								>
									{i + 1}
								</span>
								<NewsCard
									season={season}
									story={
										story.since
											? {
													...story,
													detail: [noStop(story.detail), sinceOf(story)]
														.filter(Boolean)
														.join(". "),
												}
											: story
									}
									when={dayOf(story)}
								/>
							</li>
						))}
					</ol>
				</section>
			) : null}
			<div className="sofar-lists">
				<MovedMen men={props.breakouts} season={season} title="Breakouts" />
				<Teams
					over={over}
					season={season}
					teams={props.surprises}
					title="Surprise Teams"
				/>
				<StatMen men={props.rookies} season={season} title="Top Rookies" />
				<Teams
					over={over}
					season={season}
					teams={props.letdowns}
					title="Letdowns"
				/>
				<MovedMen men={props.declines} season={season} title="Down Years" />
				{bestGames.length > 0 ? (
					<List title="Best Games">
						<Rows
							heads={[]}
							keyOf={(x) => `${x.gid}-${x.pid}`}
							list={bestGames}
							tidOf={byTid}
							cells={(x) => (
								<>
									<Who
										href={playerUrl(x.pid)}
										name={x.name}
										pid={x.pid}
										season={season}
										tid={x.tid}
									>
										<a
											href={href({
												link: { type: "game", gid: x.gid, tid: x.tid },
											})}
										>
											{x.line}
										</a>{" "}
										in {x.result}
									</Who>
									<td className="sofar-num sofar-day">{dayOf(x)}</td>
								</>
							)}
						/>
					</List>
				) : null}
				{moves.length > 0 ? (
					<List title="Biggest Moves">
						<Rows
							heads={[]}
							keyOf={(x) => x.key}
							list={moves}
							tidOf={(x) => x.tids[0]!}
							cells={(x) => (
								<>
									<Who
										href={href(x)}
										name={x.headline}
										pid={x.man?.pid}
										season={season}
										tid={x.tids[0]!}
									>
										{[
											x.kind === "signing" ? noStop(x.detail) : undefined,
											sinceOf(x),
										]
											.filter(Boolean)
											.join(" · ")}
									</Who>
									<td className="sofar-num sofar-day">{dayOf(x)}</td>
								</>
							)}
						/>
					</List>
				) : null}
				{absences.length > 0 ? (
					<List title="Missed Most">
						<Rows
							heads={["Games out", "Team"]}
							keyOf={byPid}
							list={absences}
							tidOf={byTid}
							cells={(p) => (
								<>
									<Who
										href={playerUrl(p.pid)}
										name={p.name}
										pid={p.pid}
										season={season}
										tid={p.tid}
									>
										{[
											teamOf(p.tid)?.abbrev,
											p.out && !over ? "Still out" : undefined,
										]
											.filter(Boolean)
											.join(" · ")}
									</Who>
									<td className="sofar-num">{p.missed}</td>
									<td
										className="sofar-num"
										title={`${teamOf(p.tid)?.abbrev} in those games`}
									>
										{p.won}-{p.lost}
									</td>
								</>
							)}
						/>
					</List>
				) : null}
			</div>
			<div className="sofar-lists">
				{timeline.map((group) => (
					<Month key={group.key} group={group} season={season} />
				))}
			</div>
			{props.awardsGiven ? <SeasonReviewButton season={season} /> : null}
		</div>
	);
};

const SeasonSoFar = (props: Props) => {
	const { over, season, teams } = props;
	useTitleBar({
		title: over ? "Season in Review" : "Season So Far",
		dropdown: {
			view: "seasonSoFar",
			fields: [{ key: "season", options: { type: "seasons" }, value: season }],
		},
	});
	const { userTid } = useLocal(["userTid"]);
	const hubTeams = useMemo(() => hubTeamsOf(teams, userTid), [teams, userTid]);
	return (
		<HubTeamsContext.Provider value={hubTeams}>
			<Page {...props} />
		</HubTeamsContext.Provider>
	);
};

export default SeasonSoFar;
