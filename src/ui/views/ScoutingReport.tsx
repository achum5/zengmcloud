import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import {
	DataTable,
	type DataTableRow,
} from "../components/DataTable/index.tsx";
import { WatchBlock } from "../components/WatchBlock.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import { RankTag } from "../components/SchoolRank.tsx";
import { NewsBlock } from "../components/NewsBlock.tsx";
import { WatchOnlyCheckbox } from "../components/WatchOnlyCheckbox.tsx";

// THE SCOUTING REPORT (college side): the players flagged on this device,
// each one's last game, his season beside his last five, where the draft
// board has him, and the news about them (worker views/scoutingReport.ts).

type Report = Extract<View<"scoutingReport">, { collegeLevel: true }>;
type ReportPlayer = Report["players"][number];

const made = (m: number, a: number) => ({
	value: `${m}-${a}`,
	sortValue: a === 0 ? -1 : m / a,
	searchValue: `${m}-${a}`,
});

const DAYS_SHORT = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

// A game's night, short: "12/15", or its day number.
const nightText = (last: NonNullable<ReportPlayer["last"]>) =>
	last.date !== undefined
		? `${Number(last.date.slice(5, 7))}/${Number(last.date.slice(8))}`
		: `Day ${last.day}`;

// How his last five games compare with his season: up or down a couple of
// points or more.
const Trend = ({ recent, season }: { recent: number; season: number }) => {
	const diff = recent - season;
	if (Math.abs(diff) < 2) {
		return null;
	}
	return diff > 0 ? (
		<span className="text-success" title={`Up ${diff.toFixed(1)} PTS`}>
			{" "}
			▲
		</span>
	) : (
		<span className="text-danger" title={`Down ${(-diff).toFixed(1)} PTS`}>
			{" "}
			▼
		</span>
	);
};

const nameCell = (p: ReportPlayer) =>
	wrappedPlayerNameLabels({
		pid: p.pid,
		injury: p.injury,
		jerseyNumber: p.jerseyNumber,
		skills: p.ratings.skills,
		defaultWatch: p.watch,
		firstName: p.firstName,
		firstNameShort: p.firstNameShort,
		lastName: p.lastName,
	});

const flagCell = (p: ReportPlayer) => ({
	value: <WatchBlock pid={p.pid} defaultWatch={p.watch} />,
	searchValue: p.watch,
	sortValue: p.watch,
});

const schoolCell = (p: ReportPlayer) =>
	wrappedTeamAbbrevLink({ tid: p.college?.tid, abbrev: p.college?.abbrev });

const ScoutingReport = (props: View<"scoutingReport">) => {
	useTitleBar({ title: "Scouting Report" });
	if (!props.collegeLevel) {
		return <p>Scouting Report is for leagues with college.</p>;
	}

	const { lastNight, news, players, season, teams, userTid } = props;

	const abbrevOf = (tid: number) => teams[tid]?.abbrev ?? "";

	// His school's last game, and his line in it.
	const lastCols = getCols(
		[
			"",
			"Name",
			"Team",
			{ title: "Date", desc: "His school's last game", sortType: "number" },
			{ title: "Game", desc: "Result and opponent" },
			"stat:min",
			"stat:pts",
			"stat:trb",
			"stat:ast",
			"stat:stl",
			"stat:blk",
			"stat:tov",
			{ title: "FG", desc: "Field goals made-attempted", sortType: "number" },
			{ title: "3P", desc: "Threes made-attempted", sortType: "number" },
			{ title: "FT", desc: "Free throws made-attempted", sortType: "number" },
			"stat:pm",
		],
		{ Team: { title: "School" } },
	);
	const lastRows: DataTableRow<"player">[] = players.map((p) => {
		const last = p.last;
		const line = last?.line;
		const tid = p.college?.tid;
		const won = last ? last.pts > last.oppPts : false;
		const game = last ? (
			<span className="text-nowrap">
				<a
					href={helpers.leagueUrl([
						"game_log",
						`${p.college?.abbrev}_${tid}`,
						season,
						last.gid,
					])}
				>
					{won ? "W" : "L"} {last.pts}-{last.oppPts}
					{last.overtimes > 0
						? ` (${last.overtimes > 1 ? last.overtimes : ""}OT)`
						: ""}
				</a>{" "}
				{last.home ? "vs" : "@"} <RankTag rank={last.oppRank} />
				<a
					href={helpers.leagueUrl([
						"roster",
						`${abbrevOf(last.oppTid)}_${last.oppTid}`,
						season,
					])}
				>
					{abbrevOf(last.oppTid)}
				</a>
			</span>
		) : null;
		return {
			key: p.pid,
			classNames: { "table-info": !!last?.lastNight },
			metadata: {
				type: "player" as const,
				pid: p.pid,
				season,
				playoffs: "regularSeason" as const,
			},
			data: [
				flagCell(p),
				nameCell(p),
				schoolCell(p),
				last
					? {
							value: (
								<span
									title={
										last.date !== undefined
											? `${DAYS_SHORT[new Date(`${last.date}T12:00:00Z`).getUTCDay()]}, ${formatGameDate(last.date, "full")}`
											: undefined
									}
								>
									{nightText(last)}
								</span>
							),
							sortValue: last.day,
							searchValue: nightText(last),
						}
					: null,
				game
					? {
							value: game,
							searchValue: abbrevOf(last!.oppTid),
							sortValue: last!.pts - last!.oppPts,
						}
					: null,
				line ? line.min.toFixed(0) : last ? "DNP" : null,
				line?.pts ?? null,
				line?.trb ?? null,
				line?.ast ?? null,
				line?.stl ?? null,
				line?.blk ?? null,
				line?.tov ?? null,
				line ? made(line.fg, line.fga) : null,
				line ? made(line.tp, line.tpa) : null,
				line ? made(line.ft, line.fta) : null,
				line ? helpers.plusMinus(line.pm, 0) : null,
			],
		};
	});

	// His season, his last five, and the draft board.
	const seasonCols = getCols(
		[
			"",
			"Name",
			"Pos",
			"Age",
			"Team",
			"Class",
			"Ovr",
			"Pot",
			"stat:gp",
			"stat:min",
			"stat:pts",
			"stat:trb",
			"stat:ast",
			"stat:fgp",
			"stat:tpp",
			{
				title: "Last 5",
				desc: "Points, rebounds and assists a game over his last five games",
				sortSequence: ["desc", "asc"],
				sortType: "number",
			},
			{
				title: "Odds",
				desc: "Chance he's in the coming draft",
				sortSequence: ["desc", "asc"],
				sortType: "number",
			},
			{
				title: "Proj",
				desc: "Projected pick in the coming draft",
				sortSequence: ["asc", "desc"],
				sortType: "number",
			},
		],
		{ Team: { title: "School" } },
	);
	const seasonRows: DataTableRow<"player">[] = players.map((p) => {
		const r = p.recent;
		const draft = p.draft;
		return {
			key: p.pid,
			metadata: {
				type: "player" as const,
				pid: p.pid,
				season,
				playoffs: "regularSeason" as const,
			},
			data: [
				flagCell(p),
				nameCell(p),
				p.ratings.pos,
				p.age,
				{
					value: (
						<span className="text-nowrap">
							<RankTag rank={p.rank} />
							{schoolCell(p).value}
						</span>
					),
					sortValue: p.college?.abbrev,
					searchValue: p.college?.abbrev,
				},
				p.college?.classLabel ?? null,
				p.ratings.ovr,
				p.ratings.pot,
				p.stats.gp,
				helpers.roundStat(p.stats.min, "min"),
				helpers.roundStat(p.stats.pts, "pts"),
				helpers.roundStat(p.stats.trb, "trb"),
				helpers.roundStat(p.stats.ast, "ast"),
				helpers.roundStat(p.stats.fgp, "fgp"),
				helpers.roundStat(p.stats.tpp, "tpp"),
				r.pts === undefined
					? null
					: {
							value: (
								<span className="text-nowrap">
									{r.pts.toFixed(1)} / {r.trb!.toFixed(1)} / {r.ast!.toFixed(1)}
									<Trend recent={r.pts} season={p.stats.pts ?? 0} />
								</span>
							),
							sortValue: r.pts,
							searchValue: r.pts.toFixed(1),
						},
				draft
					? {
							value: `${Math.round(100 * draft.chance)}%`,
							sortValue: draft.chance,
						}
					: null,
				draft && !draft.ifGoes
					? {
							value: draft.pick !== undefined ? `#${draft.pick}` : "Undrafted",
							sortValue: draft.pick ?? 999,
						}
					: null,
			],
		};
	});

	return (
		<>
			<div className="d-flex flex-wrap align-items-center gap-3 mb-3">
				<a href={helpers.leagueUrl(["watch_list", "perGame", "college"])}>
					Watch List
				</a>
				<WatchOnlyCheckbox />
			</div>

			{players.length === 0 ? (
				<p>No college players on your Watch List.</p>
			) : (
				<>
					<h2>
						Last game
						{lastNight?.date !== undefined ? (
							<span className="text-body-secondary fs-6 fw-normal ms-2">
								{formatGameDate(lastNight.date)}
							</span>
						) : null}
					</h2>
					<DataTable
						cols={lastCols}
						defaultSort={[3, "desc"]}
						defaultStickyCols={window.mobile ? 1 : 2}
						name="ScoutingReportLast"
						rows={lastRows}
					/>

					<h2 className="mt-3">Season</h2>
					<DataTable
						cols={seasonCols}
						defaultSort={[10, "desc"]}
						defaultStickyCols={window.mobile ? 1 : 2}
						name="ScoutingReportSeason"
						rows={seasonRows}
					/>
				</>
			)}

			{news.length > 0 ? (
				<>
					<h2 className="mt-3" style={{ marginBottom: "-0.5rem" }}>
						News
					</h2>
					<div className="row mb-1">
						{news.map((event) => (
							<div key={event.eid} className="col-xl-4 col-md-6 mt-3">
								<NewsBlock
									event={event}
									season={season}
									teams={teams}
									userTid={userTid}
								/>
							</div>
						))}
					</div>
					<a href={helpers.leagueUrl(["news", "college_watch"])}>» News Feed</a>
				</>
			) : null}
		</>
	);
};

export default ScoutingReport;
