import { type ReactNode, useMemo } from "react";
import { formatGameDate } from "../../common/calendarDates.ts";
import { getCols } from "../../common/getCols.ts";
import type { Col, View } from "../../common/types.ts";
import {
	DataTable,
	type DataTableRow,
} from "../components/DataTable/index.tsx";
import { useNewsHref } from "../components/LeagueHub/HeadlineList.tsx";
import {
	HubTeamsContext,
	hubTeamsOf,
	useHubTeam,
	useHubUserTid,
} from "../components/LeagueHub/hubTeams.ts";
import { shortStory } from "../components/LeagueHub/storyParts.ts";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { NewsCard } from "../components/NewsCard.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { SeasonReviewButton } from "../components/SeasonReview.tsx";
import { wrappedStatWithChange } from "../components/StatWithChange.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";

// THE SEASON SO FAR (worker/util/seasonSoFar.ts): the year in a few sentences,
// its biggest stories, who and what made it, and everything that happened.

type Props = View<"seasonSoFar">;
type Story = Props["timeline"][number]["stories"][number];
type Man = { pid: number; name: string; tid: number };
type Cells = DataTableRow["data"];

const dayOf = ({ date, day }: Pick<Story, "date" | "day">) =>
	date !== undefined
		? formatGameDate(date, "monthDay")
		: day !== undefined
			? `Day ${day}`
			: undefined;

// (In the order they happened, whatever the league numbers its days by.)
const dateCell = (text: string | undefined, order: number) => ({
	value: text,
	searchValue: text,
	sortValue: order,
});
const DATE: Col = {
	title: "Date",
	align: "left",
	sortSequence: ["desc", "asc"],
	searchType: "string",
	sortType: "number",
};
const STORY_COLS = ["Headline", "Details"].map((title): Col => ({
	title,
	minWidth: "200px",
}));

const WRAP = { style: { whiteSpace: "normal" } } as const;

const linkCell = (href: string, text: string) => ({
	value: <a href={href}>{text}</a>,
	searchValue: text,
	sortValue: text,
	...WRAP,
});

// (Its team's record since is told apart.)
const detailOf = (story: Story) =>
	story.note ? shortStory(story.note, 100) : story.detail;

// What every table of players here starts with.
const PLAYER_COLS = ["Name", "Pos", "Age", "Team"];
const usePlayerRow = ({
	players,
	season,
}: Pick<Props, "players" | "season">) => {
	const byPid = useMemo(
		() => new Map(players.map((p) => [p.pid, p])),
		[players],
	);
	const teamOf = useHubTeam();
	const userTid = useHubUserTid();
	const { season: currentSeason } = useLocal(["season"]);
	return (
		{ name, pid, tid }: Man,
		cells: Cells,
		{ before = [], key = pid }: { before?: Cells; key?: number | string } = {},
	): DataTableRow<"player"> => {
		const p = byPid.get(pid);
		return {
			key,
			metadata: { type: "player", pid, season, playoffs: "regularSeason" },
			data: [
				...before,
				wrappedPlayerNameLabels(
					p
						? {
								pid,
								season,
								injury: season === currentSeason ? p.injury : undefined,
								jerseyNumber: p.stats.jerseyNumber,
								skills: p.ratings.skills,
								defaultWatch: p.watch,
								firstName: p.firstName,
								firstNameShort: p.firstNameShort,
								lastName: p.lastName,
							}
						: { pid, season, legacyName: name },
				),
				p?.ratings.pos,
				p?.age,
				wrappedTeamAbbrevLink({ tid, abbrev: teamOf(tid)?.abbrev, season }),
				...cells,
			],
			classNames: {
				"table-danger": p?.hof,
				"table-info": tid === userTid,
			},
		};
	};
};

const Half = ({ children }: { children: ReactNode }) => (
	<div className="col-12 col-lg-6">{children}</div>
);

const PlayerTable = ({
	cols,
	fluid,
	name,
	rows,
	title,
}: {
	cols: Col[];
	fluid?: boolean;
	name: string;
	rows: DataTableRow<"player">[];
	title: string;
}) =>
	rows.length === 0 ? null : (
		<DataTable
			classNameWrapper="mb-3"
			cols={cols}
			controls="menu"
			defaultSort="disableSort"
			defaultStickyCols={window.mobile ? 0 : 1}
			fluid={fluid}
			name={`SeasonSoFar${name}`}
			rows={rows}
			title={<h2>{title}</h2>}
		/>
	);

// What a man averages, by the name of its column.
const AVERAGES = [
	["min", "min"],
	["pts", "pts"],
	["trb", "reb"],
	["ast", "ast"],
	["fgp", "fgp"],
	["tpp", "tpp"],
] as const;
const averages = (stats: string[]) =>
	AVERAGES.filter(([stat]) => stats.includes(stat));
const statCols = (stats: readonly string[]) =>
	stats.map((stat) => `stat:${stat}`);

const Races = ({
	awardsGiven,
	races,
	...props
}: Pick<Props, "awardsGiven" | "players" | "races" | "season">) => {
	const playerRow = usePlayerRow(props);
	const stats = averages(["pts", "trb", "ast"]);
	return (
		<PlayerTable
			fluid
			name="Awards"
			title={awardsGiven ? "Awards" : "Award Races"}
			cols={[
				{ title: "Award" },
				...getCols([...PLAYER_COLS, ...statCols(stats.map(([stat]) => stat))]),
			]}
			rows={races.flatMap(({ key, men, name }) =>
				men.map((p) =>
					playerRow(
						p,
						stats.map(([stat, own]) => helpers.roundStat(p[own], stat)),
						{
							before: [{ value: key.toUpperCase(), title: name }],
							key: `${key}-${p.pid}`,
						},
					),
				),
			)}
		/>
	);
};

// Men better or worse than they were, each beside his last season.
const Changed = ({
	men,
	name,
	title,
	...props
}: Pick<Props, "players" | "season"> & {
	men: Props["breakouts"];
	name: string;
	title: string;
}) => {
	const playerRow = usePlayerRow(props);
	const stats = averages(["min", "pts", "trb", "ast", "fgp", "tpp"]);
	return (
		<PlayerTable
			name={name}
			title={title}
			cols={getCols([
				...PLAYER_COLS,
				...statCols(["gp", ...stats.map(([stat]) => stat)]),
			])}
			rows={men.map((p) =>
				playerRow(p, [
					p.gp,
					...stats.map(([stat, own]) =>
						wrappedStatWithChange(p[own], p[own] - p.was[own], stat),
					),
				]),
			)}
		/>
	);
};

const Rookies = ({
	rookies,
	...props
}: Pick<Props, "players" | "rookies" | "season">) => {
	const playerRow = usePlayerRow(props);
	const stats = averages(["min", "pts", "trb", "ast"]);
	return rookies.length === 0 ? null : (
		<Half>
			<PlayerTable
				fluid
				name="Rookies"
				title="Top Rookies"
				cols={getCols([
					...PLAYER_COLS,
					"Pick",
					...statCols(stats.map(([stat]) => stat)),
				])}
				rows={rookies.map((p) => {
					const draft = props.players.find((x) => x.pid === p.pid)?.draft;
					return playerRow(p, [
						draft && draft.round > 0 ? `${draft.round}-${draft.pick}` : null,
						...stats.map(([stat, own]) => helpers.roundStat(p[own], stat)),
					]);
				})}
			/>
		</Half>
	);
};

const Absences = ({
	absences,
	...props
}: Pick<Props, "absences" | "players" | "season">) => {
	const playerRow = usePlayerRow(props);
	return absences.length === 0 ? null : (
		<Half>
			<PlayerTable
				fluid
				name="Absences"
				title="Biggest Injuries"
				cols={getCols([...PLAYER_COLS, "Games", "Record"], {
					Games: { desc: "Games Missed" },
					Record: { desc: "Team Record in Games Missed" },
				})}
				rows={absences.map((p) =>
					playerRow(p, [p.missed, `${p.won}-${p.lost}`]),
				)}
			/>
		</Half>
	);
};

const BestGames = ({
	bestGames,
	...props
}: Pick<Props, "bestGames" | "players" | "season">) => {
	const playerRow = usePlayerRow(props);
	const teamOf = useHubTeam();
	const { season } = props;
	const stats = ["pts", "trb", "ast", "stl", "blk", "tp"] as const;
	return (
		<PlayerTable
			name="BestGames"
			title="Best Games"
			cols={[
				...getCols([...PLAYER_COLS, ...statCols(stats), "Opp", "Result"]),
				DATE,
			]}
			rows={bestGames.map((x) => {
				const result = `${x.won ? "W" : "L"} ${x.score.join("-")}`;
				return playerRow(
					x,
					[
						...stats.map((stat) =>
							helpers.roundStat(x.stats[stat], stat, true),
						),
						wrappedTeamAbbrevLink({
							tid: x.oppTid,
							abbrev: teamOf(x.oppTid)?.abbrev,
							season,
						}),
						{
							value: (
								<a
									href={helpers.leagueUrl([
										"game_log",
										`${teamOf(x.tid)?.abbrev}_${x.tid}`,
										season,
										x.gid,
									])}
								>
									{result}
								</a>
							),
							searchValue: result,
							sortValue: x.score[0],
						},
						dateCell(dayOf(x), x.day),
					],
					{ key: `${x.gid}-${x.pid}` },
				);
			})}
		/>
	);
};

const Teams = ({
	list,
	name,
	over,
	season,
	teams,
	title,
}: Pick<Props, "over" | "season" | "teams"> & {
	list: Props["surprises"];
	name: string;
	title: string;
}) => {
	const userTid = useHubUserTid();
	if (list.length === 0) {
		return null;
	}
	const showLast = list.some((t) => t.last !== undefined);
	const winsCol = (title: string, desc: string): Col => ({
		title,
		desc,
		sortSequence: ["desc", "asc"],
		sortType: "number",
	});
	const cols = getCols([
		"Team",
		"Record",
		...(over ? [] : [winsCol("Projected", "Projected Wins")]),
		winsCol("Expected", "Expected Wins Before the Season"),
		...(showLast
			? [{ title: "Last Season", sortType: "record" } as const]
			: []),
	]);
	const rows: DataTableRow[] = list.map((t) => {
		const seasonAttrs = teams[t.tid]!;
		return {
			key: t.tid,
			data: [
				wrappedTeamLogoAndName(
					{ seasonAttrs, tid: t.tid },
					helpers.leagueUrl([
						"roster",
						`${seasonAttrs.abbrev}_${t.tid}`,
						season,
					]),
				),
				`${t.won}-${t.lost}`,
				...(over ? [] : [t.pace]),
				t.picked === undefined ? null : Math.round(t.picked),
				...(showLast ? [t.last] : []),
			],
			classNames: { "table-info": t.tid === userTid },
		};
	});
	return (
		<Half>
			<DataTable
				classNameWrapper="mb-3"
				cols={cols}
				controls="menu"
				defaultSort="disableSort"
				fluid
				name={`SeasonSoFar${name}`}
				rows={rows}
				title={<h2>{title}</h2>}
			/>
		</Half>
	);
};

const Moves = ({ moves, season }: Pick<Props, "moves" | "season">) => {
	const href = useNewsHref(season);
	const teamOf = useHubTeam();
	const userTid = useHubUserTid();
	if (moves.length === 0) {
		return null;
	}
	return (
		<DataTable
			classNameWrapper="mb-3"
			cols={[
				DATE,
				...getCols(["Team"]),
				...STORY_COLS,
				...getCols(["Record"], { Record: { desc: "Team Record Since" } }),
			]}
			controls="menu"
			defaultSort="disableSort"
			name="SeasonSoFarMoves"
			rows={moves.map((story, i) => {
				const tid = story.tids[0];
				return {
					key: story.key,
					data: [
						dateCell(dayOf(story), -i),
						wrappedTeamAbbrevLink({
							tid,
							abbrev: teamOf(tid ?? -1)?.abbrev,
							season,
						}),
						linkCell(href(story), story.headline),
						{ value: detailOf(story), ...WRAP },
						story.since ? `${story.since.won}-${story.since.lost}` : null,
					],
					classNames: {
						"table-info": userTid !== undefined && story.tids.includes(userTid),
					},
				};
			})}
			title={<h2>Biggest Moves</h2>}
		/>
	);
};

const TopStories = ({ season, top }: Pick<Props, "season" | "top">) =>
	top.length === 0 ? null : (
		<>
			<h2>Top Stories</h2>
			<div className="news-cards mb-3">
				{top.map((story) => (
					<NewsCard
						key={story.key}
						season={season}
						story={story}
						when={dayOf(story)}
					/>
				))}
			</div>
		</>
	);

const AllStories = ({
	season,
	timeline,
}: Pick<Props, "season" | "timeline">) => {
	const teamOf = useHubTeam();
	const userTid = useHubUserTid();
	const href = useNewsHref(season);
	// (The summer before is the last season's, and so are its links.)
	const hrefSummer = useNewsHref(season - 1);
	const stories = timeline.flatMap(({ part, stories }) =>
		stories.map((story) => ({ part, story })),
	);
	const rows: DataTableRow[] = stories.map(({ part, story }, i) => {
		const summer = part === "summer";
		const tid = story.tids[0];
		return {
			key: `${part}-${story.key}`,
			data: [
				dateCell(
					part === "preseason"
						? "Preseason"
						: part
							? `${summer ? season - 1 : season} offseason`
							: dayOf(story),
					stories.length - i,
				),
				wrappedTeamAbbrevLink({
					tid,
					abbrev: teamOf(tid ?? -1)?.abbrev,
					season: summer ? season - 1 : season,
				}),
				linkCell((summer ? hrefSummer : href)(story), story.headline),
				{ value: detailOf(story), ...WRAP },
			],
			classNames: {
				"table-info": userTid !== undefined && story.tids.includes(userTid),
			},
		};
	});
	return (
		<>
			<h2>All Stories</h2>
			<DataTable
				cols={[DATE, ...getCols(["Team"]), ...STORY_COLS]}
				defaultSort={[0, "desc"]}
				name="SeasonSoFarStories"
				pagination
				rows={rows}
			/>
		</>
	);
};

const Words = ({ season, words }: Pick<Props, "season" | "words">) => {
	const href = useNewsHref(season);
	return words.map((bits, i) => (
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
	));
};

const SeasonSoFar = (props: Props) => {
	const { awardsGiven, over, races, season, teams, timeline } = props;
	useTitleBar({
		title: over ? "Season in Review" : "Season So Far",
		dropdown: {
			view: "seasonSoFar",
			fields: [{ key: "season", options: { type: "seasons" }, value: season }],
		},
	});
	const regularSeasonOver = over || props.playoffs !== undefined;
	const { userTid } = useLocal(["userTid"]);
	const hubTeams = useMemo(() => hubTeamsOf(teams, userTid), [teams, userTid]);
	return (
		<HubTeamsContext.Provider value={hubTeams}>
			<MoreLinks
				type="season"
				page="season_so_far"
				season={season}
				over={awardsGiven}
			/>
			{timeline.length === 0 ? (
				<p>Nothing has happened yet.</p>
			) : (
				<>
					<div className="row">
						<Half>
							<Words {...props} />
						</Half>
						{races.length > 0 ? (
							<Half>
								<Races {...props} />
							</Half>
						) : null}
					</div>
					<TopStories {...props} />
					<Changed
						{...props}
						men={props.breakouts}
						name="Breakouts"
						title="Breakout Players"
					/>
					<Changed
						{...props}
						men={props.declines}
						name="Declines"
						title="Declining Players"
					/>
					<div className="row">
						<Teams
							{...props}
							over={regularSeasonOver}
							list={props.surprises}
							name="Surprises"
							title="Surprise Teams"
						/>
						<Teams
							{...props}
							over={regularSeasonOver}
							list={props.letdowns}
							name="Letdowns"
							title="Disappointing Teams"
						/>
						<Rookies {...props} />
						<Absences {...props} />
					</div>
					<BestGames {...props} />
					<Moves {...props} />
					<AllStories {...props} />
					{awardsGiven ? <SeasonReviewButton season={season} /> : null}
				</>
			)}
		</HubTeamsContext.Provider>
	);
};

export default SeasonSoFar;
