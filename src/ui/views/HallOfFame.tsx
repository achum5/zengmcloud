import useTitleBar from "../hooks/useTitleBar.tsx";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { View } from "../../common/types.ts";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { useLocal } from "../util/local.ts";
import { collegeAwardTypeShown } from "../../common/collegeBrands.ts";
import { schoolTid } from "../../common/college.ts";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";

const HallOfFame = ({ college, players, stats }: View<"hallOfFame">) => {
	const brand = useCollegeBrand("hallOfFame");
	useTitleBar({
		title: college ? brand.name : "Hall of Fame",
		titleLogo: college ? brand.titleLogo : undefined,
	});
	const {
		collegeBrands,
		schoolSid,
		userTid: proUserTid,
	} = useLocal(["collegeBrands", "schoolSid", "userTid"]);
	// (On the college page: the school this user coaches.)
	const userTid = college
		? schoolSid === undefined
			? undefined
			: schoolTid(schoolSid)
		: proUserTid;

	const superCols = [
		{
			title: "",
			colspan: 8,
		},
		{
			title: "Best Season",
			colspan: 2 + stats.length,
		},
		{
			title: "Career Stats",
			colspan: stats.length,
		},
	];

	const cols = getCols(
		[
			"Name",
			"Pos",
			"Drafted",
			"Retired",
			"Pick",
			"Peak Ovr",
			"MVP",
			"Titles",
			"Year",
			"Team",
			...stats.map((stat) => `stat:${stat}`),
			...stats.map((stat) => `stat:${stat}`),
		],
		college
			? {
					Retired: { title: "Left", desc: "Last College Season" },
					MVP: {
						title: "POY",
						desc: collegeAwardTypeShown(
							collegeBrands,
							"College Player of the Year",
						),
					},
					Titles: { desc: "National Titles" },
					Team: { title: "School" },
				}
			: {},
	);

	const rows: DataTableRow<"player">[] = players.map((p) => {
		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season: "career",
				playoffs: "regularSeason",
			},
			data: [
				wrappedPlayerNameLabels({
					pid: p.pid,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
				}),
				p.bestPos,
				college && p.draft.round === 0 ? null : p.draft.year,
				p.retiredYear,
				p.draft.round > 0 ? `${p.draft.round}-${p.draft.pick}` : "",
				p.peakOvr,
				p.countMvp,
				p.countTitles,
				p.bestStats.season,
				wrappedTeamAbbrevLink({
					tid: p.bestStats.tid,
					abbrev: p.bestStats.abbrev,
					season: p.bestStats.season,
				}),
				...stats.map((stat) =>
					helpers.roundStat(
						(p.bestStats as unknown as Record<string, number>)[stat],
						stat,
					),
				),
				...stats.map((stat) =>
					helpers.roundStat(
						(p.careerStats as unknown as Record<string, number>)[stat],
						stat,
					),
				),
			],
			classNames: {
				"table-danger": p.legacyTid === userTid,
				"table-info":
					userTid !== undefined &&
					p.statsTids.slice(0, p.statsTids.length - 1).includes(userTid) &&
					p.legacyTid !== userTid,
				"table-success":
					p.statsTids.at(-1) === userTid && p.legacyTid !== userTid,
			},
		};
	});

	return (
		<>
			{college ? (
				<p>
					Players are eligible to be inducted into the {brand.name} when their
					college careers end, by the pro Hall of Fame formula scaled to a
					college career. Hall of Famers who played for your school are{" "}
					<span className="text-info">highlighted in blue</span>. Hall of Famers
					who left your school are{" "}
					<span className="text-success">highlighted in green</span>. Hall of
					Famers who did the most for your school are{" "}
					<span className="text-danger">highlighted in red</span>.
				</p>
			) : (
				<p>
					Players are eligible to be inducted into the Hall of Fame after they
					retire. The formula for inclusion is very similar to{" "}
					<a href="http://espn.go.com/nba/story/_/id/8736873/nba-experts-rebuild-springfield-hall-fame-espn-magazine">
						the method described in this article
					</a>
					. Hall of Famers who played for your team are{" "}
					<span className="text-info">highlighted in blue</span>. Hall of Famers
					who retired with your team are{" "}
					<span className="text-success">highlighted in green</span>. Hall of
					Famers who played most of their career with your team are{" "}
					<span className="text-danger">highlighted in red</span>.
				</p>
			)}

			<DataTable
				cols={cols}
				defaultSort={[cols.length - 2, "desc"]}
				defaultStickyCols={window.mobile ? 0 : 1}
				name="HallOfFame"
				pagination
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default HallOfFame;
