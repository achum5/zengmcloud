import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { Col, DataTableRow } from "../components/DataTable/index.tsx";
import { schoolUrlPart } from "../../common/college.ts";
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
		return null;
	}
	return diff > 0 ? (
		<span className="text-success">+{diff}</span>
	) : (
		<span className="text-danger">{diff}</span>
	);
};

const CollegeTop25 = ({
	droppedOut,
	final,
	rows,
	season,
	week,
}: View<"collegeTop25">) => {
	useTitleBar({
		title: "Top 25",
		dropdown: {
			view: "collegeTop25",
			fields: [{ key: "season", options: { type: "seasons" }, value: season }],
		},
	});

	if (rows.length === 0) {
		return <p>No poll yet in {season}.</p>;
	}

	const cols: Col[] = [
		{ title: "#", sortType: "number", sortSequence: ["asc", "desc"] },
		{ title: "School", sortType: "string" },
		{ title: "Conf", sortType: "string" },
		{ title: "W-L", sortType: "record" },
		{
			title: "Prev",
			desc: "Rank in the poll before",
			sortType: "number",
		},
		{ title: "", desc: "Change", sortType: "number" },
	];

	const dataRows: DataTableRow[] = rows.map((r) => ({
		key: r.sid,
		data: [
			r.rank,
			{
				value: (
					<a href={helpers.leagueUrl(["school", schoolUrlPart(r), season])}>
						{r.region} {r.name}
					</a>
				),
				sortValue: r.region,
				searchValue: `${r.region} ${r.name}`,
			},
			r.conf,
			`${r.won}-${r.lost}`,
			r.prevRank ?? "",
			{
				value: <Movement rank={r.rank} prevRank={r.prevRank} />,
				sortValue:
					r.prevRank === undefined
						? 0
						: r.prevRank === null
							? 26 - r.rank
							: r.prevRank - r.rank,
			},
		],
	}));

	const label = final
		? "Final poll"
		: week === 0
			? "Preseason poll"
			: week !== undefined
				? `Week ${week}`
				: "";

	return (
		<>
			{label ? <p>{label}</p> : null}
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				hideAllControls
				name="CollegeTop25"
				nonfluid
				rows={dataRows}
			/>
			{droppedOut.length > 0 ? (
				<p className="mt-3">
					Dropped out:{" "}
					{droppedOut.map((s, i) => (
						<span key={s.sid}>
							{i > 0 ? ", " : null}
							<a href={helpers.leagueUrl(["school", schoolUrlPart(s), season])}>
								{s.region}
							</a>
						</span>
					))}
				</p>
			) : null}
		</>
	);
};

export default CollegeTop25;
