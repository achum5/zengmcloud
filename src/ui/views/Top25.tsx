import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";

const Movement = ({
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

const Top25 = (props: View<"top25">) => {
	useTitleBar({ title: "Top 25" });

	if (!props.college) {
		return <p>The Top 25 is only in college leagues.</p>;
	}
	if (props.rows.length === 0) {
		return <p>The first poll comes out when the season starts.</p>;
	}

	// BBGM's Power Rankings page (PowerRankings.tsx), the poll's order as
	// its rank.
	const showMov = props.rows.some((r) => r.mov !== undefined);
	const cols = getCols([
		"#",
		"Team",
		"Conference",
		{
			title: "Prev",
			desc: "Rank last week",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		"W",
		"L",
		...(showMov ? ["stat:mov"] : []),
	]);

	const rows: DataTableRow[] = props.rows.map((r) => ({
		key: r.tid,
		classNames: { "table-info": r.tid === props.userTid },
		data: [
			r.rank,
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
			r.conf,
			{
				value: (
					<span className="text-nowrap">
						{r.prevRank ?? ""} <Movement rank={r.rank} prevRank={r.prevRank} />
					</span>
				),
				sortValue: r.prevRank ?? 99,
			},
			r.won,
			r.lost,
			...(showMov
				? [
						{
							value:
								r.mov === undefined ? null : (
									<span
										className={
											r.mov > 0
												? "text-success"
												: r.mov < 0
													? "text-danger"
													: undefined
										}
									>
										{r.mov > 0 ? "+" : ""}
										{r.mov.toFixed(1)}
									</span>
								),
							sortValue: r.mov ?? 0,
						},
					]
				: []),
		],
	}));

	return (
		<>
			<p>
				{props.final
					? "Final poll"
					: props.week === 0
						? "Preseason poll"
						: `Week ${props.week} poll`}
			</p>
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 1 : 2}
				name="Top25"
				rows={rows}
			/>
		</>
	);
};

export default Top25;
