import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { formatGameDate } from "../../common/calendarDates.ts";
import { schoolUrlPart } from "../../common/college.ts";
import type { View } from "../../common/types.ts";

const Schedule = ({
	games,
	opponents,
	season,
}: Pick<
	Extract<View<"school">, { games: unknown }>,
	"games" | "opponents" | "season"
>) => {
	if (games.length === 0) {
		return <p>No games kept for {season}.</p>;
	}
	return (
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover table-nonfluid">
				<thead>
					<tr>
						<th>Date</th>
						<th>Opponent</th>
						<th>Result</th>
					</tr>
				</thead>
				<tbody>
					{games.map((game, i) => {
						const opp = opponents[game.oppSid]!;
						const result = game.result;
						return (
							<tr key={game.gid ?? `upcoming-${i}`}>
								<td>{formatGameDate(game.date, "monthDay")}</td>
								<td>
									<span className="text-body-secondary me-1">
										{game.neutralSite ? "vs" : game.home ? "" : "@"}
									</span>
									{opp.rank !== undefined ? (
										<span className="text-body-secondary me-1">{opp.rank}</span>
									) : null}
									<a
										href={helpers.leagueUrl([
											"school",
											schoolUrlPart({ abbrev: opp.abbrev, sid: game.oppSid }),
											season,
										])}
									>
										{opp.region}
									</a>
									{game.conf ? (
										<span
											className="text-body-secondary"
											title="Conference game"
										>
											*
										</span>
									) : null}
								</td>
								<td>
									{result && game.gid !== undefined ? (
										<a href={helpers.leagueUrl(["college_game", game.gid])}>
											<span
												className={result.won ? "text-success" : "text-danger"}
											>
												{result.won ? "W" : "L"}
											</span>{" "}
											{result.pts}-{result.oppPts}
											{result.overtimes > 0
												? ` ${result.overtimes > 1 ? result.overtimes : ""}OT`
												: null}
										</a>
									) : null}
								</td>
							</tr>
						);
					})}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	);
};

const School = (props: View<"school">) => {
	const school = props.school;

	useTitleBar({
		title: school ? `${school.region} ${school.name}` : "School",
		dropdown:
			props.school !== undefined
				? {
						view: "school",
						fields: [
							{
								key: "sid",
								options: props.schoolOptions.map((s) => ({
									key: s.sid,
									label: s.region,
									urlPart: schoolUrlPart(s),
								})),
								value: props.school.sid,
								buttons: "forward",
							},
							{
								key: "season",
								options: (props.seasons.length > 0
									? props.seasons
									: [props.season]
								)
									.toReversed()
									.map((season) => ({ key: season, label: String(season) })),
								value: props.season,
								buttons: "reverse",
							},
						],
					}
				: undefined,
	});

	if (props.school === undefined) {
		return <p>No such school.</p>;
	}

	const { games, opponents, record, roster, season } = props;
	const info = props.school;

	const cols = getCols(
		[
			"Name",
			"Pos",
			{ title: "Class", desc: "Year in school", sortType: "string" },
			"Age",
			"Ovr",
			"Pot",
			"stat:gp",
			"stat:min",
			"stat:pts",
			"stat:trb",
			"stat:ast",
			"stat:stl",
			"stat:blk",
			"stat:fgp",
			"stat:tpp",
			"stat:ftp",
		],
		{ Name: { width: "100%" } },
	);
	const classOrder = ["FR", "SO", "JR", "SR", "5TH"];

	const rows: DataTableRow[] = roster.map((p) => ({
		key: p.pid,
		data: [
			wrappedPlayerNameLabels({
				pid: p.pid,
				firstName: p.firstName,
				lastName: p.lastName,
				injury: p.injury,
				skills: p.skills,
				season,
			}),
			p.pos,
			{
				value: p.classLabel,
				sortValue: classOrder.indexOf(p.classLabel),
			},
			p.age,
			p.ovr,
			p.pot,
			p.stats.gp,
			helpers.roundStat(p.stats.min, "min"),
			helpers.roundStat(p.stats.pts, "pts"),
			helpers.roundStat(p.stats.trb, "trb"),
			helpers.roundStat(p.stats.ast, "ast"),
			helpers.roundStat(p.stats.stl, "stl"),
			helpers.roundStat(p.stats.blk, "blk"),
			helpers.roundStat(p.stats.fgp, "fgp"),
			helpers.roundStat(p.stats.tpp, "tpp"),
			helpers.roundStat(p.stats.ftp, "ftp"),
		],
	}));

	return (
		<>
			<p>
				{info.conf}
				{record ? (
					<>
						{" · "}
						{record.won}-{record.lost}, {record.wonConf}-{record.lostConf} in
						conference
						{record.rank !== undefined ? ` · No. ${record.rank}` : null}
					</>
				) : null}
				{" · "}
				<a href={helpers.leagueUrl(["college_standings", season, info.cid])}>
					Standings
				</a>
			</p>

			<div className="d-lg-flex gap-4 align-items-start">
				<div className="flex-grow-1" style={{ minWidth: 0 }}>
					<h2>Roster</h2>
					{rows.length > 0 ? (
						<DataTable
							className="mb-3"
							cols={cols}
							defaultSort={[4, "desc"]}
							defaultStickyCols={1}
							name="School"
							rows={rows}
						/>
					) : (
						<p>No players for {season}.</p>
					)}
				</div>
				<div className="flex-shrink-0">
					<h2>Schedule</h2>
					<Schedule games={games} opponents={opponents} season={season} />
				</div>
			</div>
		</>
	);
};

export default School;
