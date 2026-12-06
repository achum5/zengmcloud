import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLeagueWord } from "../hooks/useLeagueWord.ts";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { View } from "../../common/types.ts";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedCurrency } from "../components/wrappedCurrency.ts";
import { useLocal } from "../util/local.ts";
import { SalaryCapInfo } from "../components/SalaryCapInfo.tsx";
import { schoolTid } from "../../common/college.ts";
import { wrappedActionCell } from "../components/wrappedActionCell.ts";

// The college level (views/leagueFinances.ts): schools, with NIL where a team has
// its payroll and the NIL budget left where it has cap space.
const COLLEGE_TYPE = [{ key: "college", label: "College" }];

const LeagueFinances = ({ college, season, teams }: View<"leagueFinances">) => {
	const word = useLeagueWord(!!college);
	useTitleBar({
		title: `${word} Finances`,
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				...(college
					? [
							{
								key: "type",
								label: "Pro or college",
								options: COLLEGE_TYPE,
								value: "college",
							} as const,
						]
					: []),
			],
			view: "leagueFinances",
		},
	});

	const {
		budget,
		salaryCap,
		salaryCapType,
		season: currentSeason,
		schoolSid,
		userTid: proUserTid,
	} = useLocal([
		"budget",
		"salaryCap",
		"salaryCapType",
		"season",
		"schoolSid",
		"userTid",
	]);
	const userTid = college
		? schoolSid === undefined
			? undefined
			: schoolTid(schoolSid)
		: proUserTid;

	const showCapSpaceForReal = college || salaryCapType !== "none";

	let capSpaceColNames: string[] = [];
	if (showCapSpaceForReal) {
		capSpaceColNames = ["Cap Space"];
	} else {
		capSpaceColNames = [];
	}
	const collegeTitles: Record<string, { title: string; desc?: string }> =
		college
			? {
					Team: { title: "School" },
					Payroll: { title: "NIL", desc: "NIL deals this season" },
					"Cap Space": { title: "NIL Left", desc: "NIL budget left" },
				}
			: {};

	// Same for ticket price
	const showTicketPrice = season === currentSeason && budget;

	const cols = budget
		? getCols(
				[
					"Team",
					"Pop",
					"Avg Attendance",
					"Ticket Price",
					"Revenue",
					"Profit",
					"Cash",
					"Payroll",
					...capSpaceColNames,
					"Roster Spots",
					...(college ? [] : ["Trade"]),
					"Scouting",
					"Coaching",
					"Health",
					"Facilities",
				],
				collegeTitles,
			)
		: getCols(
				[
					"Team",
					"Pop",
					"Avg Attendance",
					"Payroll",
					...capSpaceColNames,
					"Roster Spots",
					...(college ? [] : ["Trade"]),
				],
				collegeTitles,
			);

	const rows = teams.map((t) => {
		// Display the current actual payroll for this season, or the salary actually paid out for prior seasons
		const payroll = t.seasonAttrs.payrollOrSalaryPaid;

		const data: DataTableRow["data"] = [
			wrappedTeamLogoAndName(
				t,
				helpers.leagueUrl([
					"team_finances",
					`${t.seasonAttrs.abbrev}_${t.seasonAttrs.tid}`,
				]),
			),
			helpers.numberWithCommas(Math.round(t.seasonAttrs.pop * 1_000_000)),
			helpers.numberWithCommas(Math.round(t.seasonAttrs.att)),
			...(budget
				? [
						showTicketPrice ? wrappedCurrency(t.budget.ticketPrice, "") : null,
						wrappedCurrency(t.seasonAttrs.revenue, "M"),
						wrappedCurrency(t.seasonAttrs.profit, "M"),
						wrappedCurrency(t.seasonAttrs.cash, "M"),
					]
				: []),
			wrappedCurrency(payroll, "M"),
		];

		// Since we don't store historical salary cap data, only show cap space for current season
		if (college) {
			const nilSpace = (t as { nilSpace?: number }).nilSpace;
			data.push(
				nilSpace === undefined ? null : wrappedCurrency(nilSpace, "M"),
				season === currentSeason ? t.rosterSpots : null,
			);
		} else if (season === currentSeason) {
			if (showCapSpaceForReal) {
				data.push(wrappedCurrency(salaryCap / 1000 - payroll, "M"));
			}
			data.push(t.rosterSpots);
		} else {
			if (showCapSpaceForReal) {
				data.push(null);
			}
			data.push(null);
		}

		if (!college) {
			data.push(
				wrappedActionCell(
					<button
						className="btn btn-light-bordered btn-xs"
						onClick={async () => {
							await toWorker("actions", "tradeFor", { tid: t.seasonAttrs.tid });
						}}
					>
						Trade With
					</button>,
				),
			);
		}
		data.push(
			t.seasonAttrs.expenseLevels.scouting,
			t.seasonAttrs.expenseLevels.coaching,
			t.seasonAttrs.expenseLevels.health,
			t.seasonAttrs.expenseLevels.facilities,
		);

		return {
			key: t.tid,
			data,
			classNames: {
				"table-info": t.tid === userTid,
			},
		};
	});

	return (
		<>
			{college ? null : <SalaryCapInfo className="mb-3" />}

			<DataTable
				cols={cols}
				defaultSort={[5, "desc"]}
				defaultStickyCols={1}
				name="LeagueFinances"
				rows={rows}
			/>
		</>
	);
};

export default LeagueFinances;
