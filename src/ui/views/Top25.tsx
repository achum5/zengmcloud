import { Fragment } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import { WatchOnlyCheckbox } from "../components/WatchOnlyCheckbox.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import {
	teamMovOrDiffStat,
	wrappedTeamMovOrDiff,
} from "../components/MovOrDiff.tsx";

export const Movement = ({
	rank,
	prevRank,
}: {
	rank: number;
	prevRank: number | null | undefined;
}) => {
	if (prevRank === undefined) {
		return null;
	}
	if (prevRank === null) {
		return <span className="text-body-secondary">New</span>;
	}
	const diff = prevRank - rank;
	if (diff === 0) {
		return <span className="text-body-secondary">–</span>;
	}
	return diff > 0 ? (
		<span className="text-success">▲{diff}</span>
	) : (
		<span className="text-danger">▼{-diff}</span>
	);
};

// A list of schools as the real poll prints them: "Region 112, Region 87".
export const SchoolList = ({
	schools,
	season,
	value,
}: {
	schools: { tid: number; abbrev: string; region: string }[];
	season: number;
	value: (i: number) => number;
}) => (
	<>
		{schools.map((t, i) => (
			<span key={t.tid}>
				{i > 0 ? ", " : null}
				<a href={helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, season])}>
					{t.region}
				</a>{" "}
				{helpers.numberWithCommas(value(i))}
			</span>
		))}
	</>
);

const Top25 = (props: View<"top25">) => {
	const weeks = props.college ? props.weeks : [];
	const brand = useCollegeBrand("top25");
	useTitleBar({
		title: brand.name,
		titleLogo: brand.titleLogo,
		dropdown:
			weeks.length > 0
				? {
						fields: [
							{
								key: "week",
								label: "Week",
								options: weeks,
								value: props.college ? props.week : 0,
								buttons: "forward",
								alwaysShow: true,
							},
						],
						urlOverride: ({ week }) => ["top_25", week],
					}
				: undefined,
	});

	if (!props.college) {
		return <p>The Top 25 is only in college leagues.</p>;
	}
	if (props.rows.length === 0) {
		return <p>The first poll comes out when the season starts.</p>;
	}

	const ballotsUrl = (team: string) =>
		helpers.leagueUrl(["top_25_ballots", props.week, team]);

	// BBGM's Power Rankings page (PowerRankings.tsx), the poll's order as
	// its rank, with the media poll's points.
	const showMov = props.rows.some((r) => r.stats !== undefined);
	const showPoints = props.rows.some((r) => r.points !== undefined);
	const cols = getCols([
		"#",
		"Team",
		"W",
		"L",
		...(showPoints
			? [
					{
						title: "Pts",
						desc: "Poll points (25 for a first-place vote down to 1 for 25th)",
						sortSequence: ["desc", "asc"],
						sortType: "number",
					} as const,
					{
						title: "1st",
						desc: "First-place votes",
						sortSequence: ["desc", "asc"],
						sortType: "number",
					} as const,
				]
			: []),
		{
			title: "Prev",
			desc: "Rank in the poll before",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		"Conference",
		...(showMov ? [`stat:${teamMovOrDiffStat}`] : []),
		// (Watch List only: the flagged players there.)
		...(props.watchOnly
			? [{ title: "Watch List", desc: "Your flagged players there" }]
			: []),
	]);

	const rows: DataTableRow[] = props.rows.map((r) => ({
		key: r.tid,
		classNames: { "table-info": r.tid === props.userTid },
		data: [
			{ value: r.tied ? `T-${r.rank}` : r.rank, sortValue: r.rank },
			wrappedTeamLogoAndName(
				{
					tid: r.tid,
					seasonAttrs: {
						abbrev: r.abbrev,
						region: r.region,
						name: r.name,
						imgURL: r.imgURL,
					},
				},
				helpers.leagueUrl(["roster", `${r.abbrev}_${r.tid}`, props.season]),
			),
			r.won,
			r.lost,
			...(showPoints
				? [
						{
							value:
								r.points === undefined ? null : props.hasBallots ? (
									<a href={ballotsUrl(`${r.abbrev}_${r.tid}`)}>
										{helpers.numberWithCommas(r.points)}
									</a>
								) : (
									helpers.numberWithCommas(r.points)
								),
							searchValue:
								r.points === undefined
									? undefined
									: helpers.numberWithCommas(r.points),
							sortValue: r.points ?? 0,
						},
						{
							value: r.firstPlace ? r.firstPlace : null,
							sortValue: r.firstPlace ?? 0,
						},
					]
				: []),
			{
				value: (
					<span className="text-nowrap">
						{r.prevRank ?? ""} <Movement rank={r.rank} prevRank={r.prevRank} />
					</span>
				),
				searchValue: r.prevRank ?? "",
				sortValue: r.prevRank ?? 99,
			},
			r.conf,
			...(showMov ? [r.stats ? wrappedTeamMovOrDiff(r.stats) : null] : []),
			...(props.watchOnly
				? [
						{
							value: (
								<span className="text-nowrap">
									{(r.watched ?? []).map((p, i) => (
										<Fragment key={p.pid}>
											{i > 0 ? ", " : null}
											<a href={helpers.leagueUrl(["player", p.pid])}>
												{p.name}
											</a>
										</Fragment>
									))}
								</span>
							),
							searchValue: (r.watched ?? []).map((p) => p.name).join(" "),
							sortValue: r.watched?.length ?? 0,
						},
					]
				: []),
		],
	}));

	return (
		<>
			<WatchOnlyCheckbox className="mb-2" />
			{props.voters !== undefined ? (
				<p>
					{props.voters} voters
					{props.hasBallots ? (
						<>
							{" "}
							· <a href={ballotsUrl("all")}>Ballots</a>
						</>
					) : null}
				</p>
			) : null}
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 1 : 2}
				name="Top25"
				rows={rows}
			/>
			{props.others.length > 0 ? (
				<p className="mt-3">
					<b>Others receiving votes:</b>{" "}
					<SchoolList
						schools={props.others}
						season={props.season}
						value={(i) => props.others[i]!.points}
					/>
				</p>
			) : null}
			{props.dropped.length > 0 ? (
				<p>
					<b>Dropped from rankings:</b>{" "}
					<SchoolList
						schools={props.dropped}
						season={props.season}
						value={(i) => props.dropped[i]!.prevRank}
					/>
				</p>
			) : null}
		</>
	);
};

export default Top25;
