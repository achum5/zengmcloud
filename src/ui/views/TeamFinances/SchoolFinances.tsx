import type { ReactNode } from "react";
import type { View } from "../../../common/types.ts";
import { useLocal } from "../../util/local.ts";
import { getCols } from "../../../common/getCols.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import type { DataTableRow } from "../../components/DataTable/index.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import { fmtNil } from "../../components/CollegeNil.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { dropdownOptions } from "../../hooks/useDropdownOptions.tsx";
import { helpers } from "../../util/helpers.ts";
import { BarGraph } from "./BarGraph.tsx";

// A school on the Team Finances page (worker views/collegeFinances.ts): the
// same page, NIL where a pro team has salaries, its athletic director where
// a pro team has its expense levels.

type Props = Pick<View<"teamFinances">, "show" | "tid"> & {
	school: NonNullable<View<"teamFinances">["school"]>;
	// The expense levels form (index.tsx FinancesForm).
	form: ReactNode;
};

const highlightZeroNegative = (amount: number) => {
	const text = fmtNil(amount);
	return amount <= 0 ? <span className="text-danger">{text}</span> : text;
};

const signed = (x: number, digits: number, suffix = "") =>
	`${x > 0 ? "+" : ""}${x.toFixed(digits)}${suffix}`;

export const SchoolFinances = ({ form, school, show, tid }: Props) => {
	const { budget: budgetOn } = useLocal(["budget"]);
	useTitleBar({
		title: "Team Finances",
		dropdown: {
			fields: [
				{ key: "team", options: { type: "teams" }, value: tid },
				{ key: "show", options: dropdownOptions.shows, value: show },
			],
			view: "teamFinances",
		},
	});

	const {
		adGrades,
		adMove,
		barData,
		baseBudget,
		committed,
		maxStadiumCapacity,
		nilBudget,
		numGames,
		payroll,
		players,
		season,
	} = school;

	const cols = getCols(
		["Name", "Pos", "Age", "Ovr", "Pot", "Class", "Season", "Season"],
		{
			Class: { sortSequence: ["desc", "asc"], sortType: "number" },
		},
	);
	cols[6]!.title = String(season);
	cols[7]!.title = String(season + 1);

	const rows: DataTableRow[] = players.map((p) => ({
		key: p.pid,
		data: [
			wrappedPlayerNameLabels({
				injury: p.injury,
				pid: p.pid,
				defaultWatch: p.watch,
				firstName: p.firstName,
				lastName: p.lastName,
				skills: p.ratings.skills,
			}),
			p.ratings.pos,
			p.age,
			p.ratings.ovr,
			p.ratings.pot,
			{ value: p.classLabel, sortValue: p.classSort },
			{
				value: p.nil === undefined ? null : fmtNil(p.nil),
				sortValue: p.nil ?? -1,
			},
			{
				value:
					p.nextNil === undefined ? null : p.offered ? (
						<i>{fmtNil(p.nextNil)}</i>
					) : (
						fmtNil(p.nextNil)
					),
				sortValue: p.nextNil ?? -1,
			},
		],
	}));

	const footer = [
		{
			data: ["", "", "", "", "", "Totals", fmtNil(payroll), fmtNil(committed)],
		},
		{
			data: [
				"",
				"",
				"",
				"",
				"",
				"Under Budget",
				null,
				highlightZeroNegative(nilBudget - committed),
			],
		},
	];

	type Row = (typeof barData)[number];
	const classNameOverride = (row: Row) =>
		row.champ ? "bar-graph-4" : undefined;
	const champSuffix = (row: Row) => (row.champ ? ", won national title" : "");

	return (
		<>
			<MoreLinks type="team" page="team_finances" tid={tid} />

			<p>
				This season's NIL payroll is <b>{fmtNil(payroll)}</b>. Next season's NIL
				so far (<b>{fmtNil(committed)}</b>) is{" "}
				{committed > nilBudget ? "above" : "below"} the NIL budget (
				<b>{fmtNil(nilBudget)}</b>).
			</p>

			<h2>Player NIL</h2>

			<p>
				You can let players go on the{" "}
				<a href={helpers.leagueUrl(["retention"])}>Stay or Leave</a> page.
				Offers out to recruits are <i>shown in italics</i>.
			</p>

			<DataTable
				cols={cols}
				defaultSort={[6, "desc"]}
				name="SchoolFinances"
				nonfluid
				footer={footer}
				rows={rows}
			/>

			<div className="row">
				<div className="col-md-3 col-sm-2">
					<h3>Wins</h3>
					<div className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["won"]}
							tooltip={(row) => `${row.season}: ${row.won}${champSuffix(row)}`}
							ylim={[0, numGames]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>Prestige</h3>
					<div className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["prestige"]}
							tooltip={(row) =>
								`${row.season}: ${Math.round(row.prestige)}${champSuffix(row)}`
							}
							ylim={[0, 100]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>Region Population</h3>
					<div className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["pop"]}
							tooltip={(row) =>
								`${row.season}: ${row.pop.toFixed(1)}M${champSuffix(row)}`
							}
							ylim={[0, 5]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>Average Attendance</h3>
					<div className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["att"]}
							tooltip={(row) =>
								`${row.season}: ${helpers.numberWithCommas(
									Math.round(row.att),
								)}${champSuffix(row)}`
							}
							ylim={[0, maxStadiumCapacity]}
							classNameOverride={classNameOverride}
						/>
					</div>
				</div>
				{budgetOn ? (
					<div className="col-lg-4 col-md-3 col-sm-3 mb-3">
						<h3>Revenue</h3>
						<div className="bar-graph-large">
							<BarGraph
								data={barData}
								y={[
									"revenuesMedia",
									"revenuesDonations",
									"revenuesTicket",
									"revenuesTourney",
								]}
								tooltip={(row, y) => {
									const text = {
										revenuesMedia: "conference media revenue",
										revenuesDonations: "booster and sponsor revenue",
										revenuesTicket: "ticket revenue",
										revenuesTourney: "tournament revenue",
									};
									return `${row.season} ${text[y]}: ${helpers.formatCurrency(
										row[y],
										"M",
										1,
									)}`;
								}}
							/>
						</div>
						<br />
						<br />
						<h3>Expenses</h3>
						<div className="bar-graph-large">
							<BarGraph
								data={barData}
								y={[
									"expensesNil",
									"expensesScouting",
									"expensesCoaching",
									"expensesHealth",
									"expensesFacilities",
								]}
								tooltip={(row, y) => {
									const text = {
										expensesNil: "NIL",
										expensesScouting: "scouting",
										expensesCoaching: "coaching",
										expensesHealth: "health",
										expensesFacilities: "facilities",
									};
									return `${row.season} ${text[y]}: ${helpers.formatCurrency(
										row[y],
										"M",
										1,
									)}`;
								}}
							/>
						</div>
						<br />
						<br />
						<h3>Cash (cumulative)</h3>
						<div className="bar-graph-medium">
							<BarGraph
								data={barData}
								y={["cash"]}
								tooltip={(row) =>
									`${row.season}: ${helpers.formatCurrency(
										row.cash,
										"M",
										1,
									)}${champSuffix(row)}`
								}
								classNameOverride={classNameOverride}
							/>
						</div>
					</div>
				) : null}
				{budgetOn ? (
					<div className="col-lg-5 col-md-6 col-sm-7">{form}</div>
				) : null}
			</div>

			<h2 className="mt-3">Athletic Director</h2>
			<p>
				NIL budget: <b>{fmtNil(nilBudget)}</b> ({fmtNil(baseBudget)} for a
				program of its prestige,{" "}
				<span
					className={
						adMove > 0.005
							? "text-success"
							: adMove < -0.005
								? "text-danger"
								: undefined
					}
				>
					{signed(adMove * 100, 0, "%")}
				</span>{" "}
				from his grades)
			</p>
			{adGrades.length === 0 ? (
				<p>No seasons graded yet.</p>
			) : (
				<table className="table table-sm table-nocolor w-auto">
					<thead>
						<tr>
							<th>Season</th>
							<th title="Win% over or under a program of its prestige">Wins</th>
							<th title="Tournament rounds over or under a program of its prestige">
								Postseason
							</th>
							{budgetOn ? (
								<th title="Profit over or under a program of its prestige">
									Money
								</th>
							) : null}
							<th>Grade</th>
						</tr>
					</thead>
					<tbody>
						{adGrades.toReversed().map((row) => (
							<tr key={row.season}>
								<td>{row.season}</td>
								<td>{signed(row.wins * 100, 1, "%")}</td>
								<td>{signed(row.postseason, 1)}</td>
								{budgetOn ? (
									<td>
										{row.money === undefined
											? null
											: `${row.money > 0 ? "+" : ""}${fmtNil(row.money)}`}
									</td>
								) : null}
								<td
									className={
										row.grade > 0
											? "text-success"
											: row.grade < 0
												? "text-danger"
												: undefined
									}
								>
									{signed(row.grade, 2)}
								</td>
							</tr>
						))}
					</tbody>
				</table>
			)}

			{budgetOn ? null : (
				<p className="text-danger mt-3">
					The budget is disabled in this league, so most of the information
					usually shown here is hidden. You can change the budget setting in{" "}
					<a href={helpers.leagueUrl(["god_mode"])}>God Mode</a>.
				</p>
			)}
		</>
	);
};
