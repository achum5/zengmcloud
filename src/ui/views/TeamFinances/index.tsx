import {
	type ChangeEvent,
	type SubmitEvent,
	Fragment,
	useEffect,
	useState,
	type ReactNode,
} from "react";
import { DataTable } from "../../components/DataTable/index.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { dropdownOptions } from "../../hooks/useDropdownOptions.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import { getCols } from "../../../common/getCols.ts";
import { useLocal } from "../../util/local.ts";
import { hardCapForTid } from "../../../common/getHardCap.ts";
import type { View } from "../../../common/types.ts";
import { PHASE } from "../../../common/constants.ts";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { Col, DataTableRow } from "../../components/DataTable/index.tsx";
import {
	DEFAULT_LEVEL,
	MAX_LEVEL,
	coachingEffect,
	facilitiesEffectAttendance,
	facilitiesEffectMood,
	healthEffect,
	levelToAmount,
	levelToEffect,
	scoutingEffectCutoff,
	scoutingEffectStddev,
} from "../../../common/budgetLevels.ts";
import {
	schoolExpenseAmount,
	schoolFacilitiesEffect,
	schoolScoutingEffect,
} from "../../../common/collegeBudget.ts";
import clsx from "clsx";
import { CurrencyInputGroup } from "../../components/CurrencyInputGroup.tsx";
import { useBlocker } from "../../hooks/useBlocker.ts";
import { gradientStyleFactory } from "../../util/gradientStyleFactory.ts";
import { BarGraph } from "./BarGraph.tsx";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { SalaryCapInfo } from "../../components/SalaryCapInfo.tsx";
import { getAdjustedTicketPrice } from "../../../common/getAdjustedTicketPrice.ts";
import { contractValueCell } from "../../util/contractValueCell.tsx";
import { formatDecimal } from "../../../common/formatDecimal.ts";

const paddingLeft85 = { paddingLeft: 85 };

const formatTicketPrice = (ticketPrice: number) => {
	// Never show just one decimal place, because it's cents
	if (!Number.isInteger(ticketPrice) && Number.isInteger(ticketPrice * 10)) {
		return ticketPrice.toFixed(2);
	}
	return String(ticketPrice);
};

type BudgetKey = "scouting" | "coaching" | "health" | "facilities";

const roundEffect = (effect: number, includePlusSign: boolean) => {
	return `${includePlusSign && effect >= 0 ? "+" : ""}${formatDecimal(effect, {
		maximumFractionDigits: 2,
		minimumFractionDigits: 0,
	})}`;
};

const GradientStyle = ({
	children,
	level,
}: {
	children: ReactNode;
	level: number;
}) => {
	const gradientStyle = gradientStyleFactory(-0.9, -0.05, 0.05, 0.9);

	return <span style={gradientStyle(levelToEffect(level))}>{children}</span>;
};

const BudgetEffect = ({
	type,
	level,
	school,
}: {
	type: BudgetKey;
	level: number;
	// A school (collegeLevel/budget.ts): scouting speeds up recruits'
	// ratings, facilities draw recruits, and its own size's level.
	school?: { autoLevel: number };
}) => {
	if (school && type === "scouting") {
		const effect = schoolScoutingEffect(level, school.autoLevel);
		return (
			<>
				<GradientStyle level={level}>
					{roundEffect(100 * effect, true)}%
				</GradientStyle>{" "}
				recruit scouting speed
			</>
		);
	}

	if (school && type === "facilities") {
		return (
			<>
				<GradientStyle level={level}>
					{roundEffect(
						// (A visit is worth 6 + 8% of facilities: recruiting.ts.)
						0.08 * schoolFacilitiesEffect(level, school.autoLevel),
						true,
					)}
				</GradientStyle>{" "}
				recruit interest on visits
				<br />
				<GradientStyle level={level}>
					{roundEffect(400 * facilitiesEffectAttendance(level), true)}%
				</GradientStyle>{" "}
				ticket demand
			</>
		);
	}

	if (type === "scouting") {
		const effectCutoff = scoutingEffectCutoff(level);
		const effectStddev = scoutingEffectStddev(level);
		return (
			<>
				Ratings error stddev:{" "}
				<GradientStyle level={level}>
					{roundEffect(effectStddev, false)}
				</GradientStyle>
				<br />
				Maximum ratings error:{" "}
				<GradientStyle level={level}>{effectCutoff}</GradientStyle>
			</>
		);
	}

	if (type === "coaching") {
		const effect = coachingEffect(level);
		if (effect === 0) {
			return "Normal progs";
		}

		return (
			<>
				<GradientStyle level={level}>
					{roundEffect(100 * effect, true)}%
				</GradientStyle>{" "}
				positive progs
				<br />
				<GradientStyle level={level}>
					{roundEffect(-100 * effect, true)}%
				</GradientStyle>{" "}
				negative progs
			</>
		);
	}

	if (type === "health") {
		const effect = healthEffect(level);
		if (effect === 0) {
			return "Normal injury duration";
		}

		return (
			<>
				<GradientStyle level={level}>
					{roundEffect(100 * effect, true)}%
				</GradientStyle>{" "}
				injury duration
			</>
		);
	}

	const effectMood = facilitiesEffectMood(level);
	const effectAttendance = facilitiesEffectAttendance(level);
	return (
		<>
			<GradientStyle level={level}>
				{roundEffect(effectMood, true)}
			</GradientStyle>{" "}
			player mood
			<br />
			<GradientStyle level={level}>
				{roundEffect(100 * effectAttendance, true)}%
			</GradientStyle>{" "}
			ticket demand
		</>
	);
};

export const FinancesForm = ({
	autoTicketPrice,
	gameSimInProgress,
	otherTeamTicketPrices,
	school,
	t,
	tid,
}: Pick<
	View<"teamFinances">,
	"autoTicketPrice" | "otherTeamTicketPrices" | "tid"
> & {
	t: Pick<
		View<"teamFinances">["t"],
		| "budget"
		| "adjustForInflation"
		| "autoTicketPrice"
		| "expenseLevelsLastThree"
	>;
	gameSimInProgress: boolean;
	// A school's budget (worker views/teamFinances.ts): its own costs and wording, and
	// only its coach can change it.
	school?: {
		prestige: number;
		autoLevel: number;
		editable: boolean;
		moneyScale: number;
	};
}) => {
	const { challengeNoRatings, godMode, salaryCap, spectator, phase, userTid } =
		useLocal([
			"challengeNoRatings",
			"godMode",
			"salaryCap",
			"spectator",
			"phase",
			"userTid",
		]);

	const { dirty, setDirty } = useBlocker();

	const [state, setState] = useState({
		saving: false,
		coaching: String(t.budget.coaching),
		facilities: String(t.budget.facilities),
		health: String(t.budget.health),
		scouting: String(t.budget.scouting),
		ticketPrice: formatTicketPrice(t.budget.ticketPrice),
		adjustForInflation: t.adjustForInflation,
		autoTicketPrice: t.autoTicketPrice,
	});

	useEffect(() => {
		if (!dirty) {
			setState((state2) => ({
				...state2,
				coaching: String(t.budget.coaching),
				facilities: String(t.budget.facilities),
				health: String(t.budget.health),
				scouting: String(t.budget.scouting),
				ticketPrice: formatTicketPrice(t.budget.ticketPrice),
				adjustForInflation: t.adjustForInflation,
				autoTicketPrice: t.autoTicketPrice,
			}));
		}
	}, [dirty, t]);

	const setStateValue = <Name extends Exclude<keyof typeof state, "saving">>(
		name: Name,
		value: (typeof state)[Name],
	) => {
		setState((state2) => ({
			...state2,
			[name]: value,
		}));
		setDirty(true);
	};

	const handleChange =
		(name: Exclude<keyof typeof state, "dirty" | "saving">) =>
		(event: ChangeEvent<HTMLInputElement>) => {
			if (name === "adjustForInflation" || name === "autoTicketPrice") {
				setStateValue(name, event.target.checked);
			} else {
				setStateValue(name, event.target.value);
			}
		};

	const handleSubmit = async (event: SubmitEvent) => {
		event.preventDefault();

		setState((state2) => ({ ...state2, saving: true }));

		const budgetAmounts = {
			// Convert from [millions of dollars] to [thousands of dollars] rounded to the nearest $10k
			coaching: helpers.bound(
				Math.round(helpers.localeParseFloat(state.coaching)),
				1,
				MAX_LEVEL,
			),
			facilities: helpers.bound(
				Math.round(helpers.localeParseFloat(state.facilities)),
				1,
				MAX_LEVEL,
			),
			health: helpers.bound(
				Math.round(helpers.localeParseFloat(state.health)),
				1,
				MAX_LEVEL,
			),
			scouting: helpers.bound(
				Math.round(helpers.localeParseFloat(state.scouting)),
				1,
				MAX_LEVEL,
			),

			// Already in [dollars]
			ticketPrice: helpers.bound(
				helpers.localeParseFloat(
					helpers.localeParseFloat(state.ticketPrice).toFixed(2),
				),
				0,
				Infinity,
			),
		};

		await toWorker("main", "updateBudget", {
			budgetLevels: budgetAmounts,
			adjustForInflation: state.adjustForInflation || state.autoTicketPrice,
			autoTicketPrice: state.autoTicketPrice,
			...(school ? { school: true as const } : {}),
		});

		showNotification({
			type: "success",
			text: "Saved team finance settings.",
		});

		setState((state2) => ({
			...state2,
			saving: false,
		}));
		setDirty(false);
	};

	const canEdit = school ? school.editable : tid === userTid && !spectator;

	const warningMessage =
		gameSimInProgress && canEdit ? (
			<div className="text-danger mb-2">Stop game simulation to edit.</div>
		) : null;

	const formDisabled = gameSimInProgress || !canEdit;

	const expenseCategories: {
		key: BudgetKey;
		title: string;
	}[] = [
		{
			key: "scouting",
			title: "Scouting",
		},
		{
			key: "coaching",
			title: "Coaching",
		},
		{
			key: "health",
			title: "Health",
		},
		{
			key: "facilities",
			title: "Facilities",
		},
	];

	const ticketPriceForRank = state.autoTicketPrice
		? autoTicketPrice
		: helpers.localeParseFloat(state.ticketPrice);
	const ticketPriceRankIndex = otherTeamTicketPrices.findIndex(
		(price) => price < ticketPriceForRank,
	);
	const ticketPriceRank =
		ticketPriceRankIndex < 0
			? otherTeamTicketPrices.length + 1
			: ticketPriceRankIndex + 1;

	const [projectedAttendance, setProjectedAttendance] = useState<
		number | undefined
	>();
	useEffect(() => {
		let mounted = true;
		(async () => {
			const attendance = await toWorker("main", "getProjectedAttendance", {
				tid,
				ticketPrice: ticketPriceForRank,
			});

			if (mounted) {
				setProjectedAttendance(attendance);
			}
		})();

		return () => {
			mounted = false;
		};
	}, [ticketPriceForRank, tid]);

	return (
		<form onSubmit={handleSubmit} className="mb-3">
			{warningMessage}
			<h2>
				Expense levels{" "}
				<HelpPopover title="Expense levels">
					<p>
						Expense levels can be set between 1 and {MAX_LEVEL}. {DEFAULT_LEVEL}{" "}
						is neutral, and at the high end there are diminishing returns to
						increasing the level.
					</p>
					<p>Effects are based on your spending over the past 3 seasons.</p>
				</HelpPopover>
			</h2>
			<div className="d-flex flex-column gap-3">
				{expenseCategories.map((expenseCategory) => {
					const level = state[expenseCategory.key];
					const levelInt = helpers.bound(
						Math.round(helpers.localeParseFloat(state[expenseCategory.key])),
						1,
						MAX_LEVEL,
					);
					const levelThree = t.expenseLevelsLastThree[expenseCategory.key];

					const formDisabledKey =
						formDisabled ||
						(expenseCategory.key === "scouting" && challengeNoRatings);

					return (
						<div key={expenseCategory.key}>
							<h3>{expenseCategory.title} expense level</h3>
							<div className="d-flex">
								<div>
									<div
										className="input-group mb-1"
										style={{
											width: 120,
										}}
									>
										<button
											className="btn btn-secondary"
											type="button"
											disabled={
												formDisabledKey ||
												Number.isNaN(levelInt) ||
												levelInt <= 1
											}
											onClick={() => {
												setStateValue(
													expenseCategory.key,
													String(levelInt - 1),
												);
											}}
										>
											−
										</button>
										<input
											type="text"
											className="form-control text-center"
											aria-label={`${expenseCategory.title} expense level`}
											disabled={formDisabledKey}
											onChange={handleChange(expenseCategory.key)}
											value={level}
											inputMode="numeric"
										/>
										<button
											className="btn btn-secondary"
											type="button"
											disabled={
												formDisabledKey ||
												Number.isNaN(levelInt) ||
												levelInt >= MAX_LEVEL
											}
											onClick={() => {
												setStateValue(
													expenseCategory.key,
													String(levelInt + 1),
												);
											}}
										>
											+
										</button>
									</div>
									<div>Average of last 3 seasons: {levelThree}</div>
									<div>
										Current annual cost:{" "}
										{Number.isNaN(levelInt)
											? "???"
											: helpers.formatCurrency(
													(school
														? schoolExpenseAmount(
																levelInt,
																school.prestige,
																school.moneyScale,
															)
														: levelToAmount(levelInt, salaryCap)) / 1000,
													"M",
												)}
									</div>
								</div>
								<div className="row ms-3" style={{ width: 350 }}>
									{expenseCategory.key === "scouting" && godMode ? (
										<div className="col-12">
											Scouting does nothing in God Mode because you always see
											accurate ratings.
										</div>
									) : (
										<>
											<div className="col-6">
												<h4>Current effect</h4>
												<BudgetEffect
													type={expenseCategory.key}
													level={levelThree}
													school={school}
												/>
											</div>
											{levelInt !== levelThree ? (
												<div className="col-6">
													<h4>
														After 3 years at level{" "}
														{Number.isNaN(levelInt) ? "???" : levelInt}
													</h4>
													<BudgetEffect
														type={expenseCategory.key}
														level={levelInt}
														school={school}
													/>
												</div>
											) : null}
										</>
									)}
								</div>
							</div>
						</div>
					);
				})}
			</div>
			<h2 className="mt-4">
				Ticket price{" "}
				<HelpPopover title="Revenue Settings">
					Set your ticket price too high, and attendance will decrease and some
					fans will resent you for it. Set it too low, and you're not maximizing
					your profit.
				</HelpPopover>
			</h2>
			<div className="d-flex align-items-center">
				<CurrencyInputGroup
					style={{
						width: 115,
					}}
				>
					{state.autoTicketPrice ? (
						<input
							type="text"
							className="form-control"
							aria-label="Ticket price"
							disabled
							value={formatTicketPrice(autoTicketPrice)}
						/>
					) : (
						<input
							type="text"
							className="form-control"
							aria-label="Ticket price"
							disabled={formDisabled || state.autoTicketPrice}
							onChange={handleChange("ticketPrice")}
							value={state.ticketPrice}
							inputMode="decimal"
						/>
					)}
				</CurrencyInputGroup>
				<div className="ms-3">
					<div>Ticket price rank: #{ticketPriceRank}</div>
					<div>
						Projected attendance:{" "}
						{projectedAttendance !== undefined
							? helpers.numberWithCommas(projectedAttendance)
							: ""}
					</div>
				</div>
			</div>
			{phase === PHASE.PLAYOFFS && !school ? (
				<div className="mt-1 text-warning">
					Playoffs price:{" "}
					{helpers.formatCurrency(
						getAdjustedTicketPrice(
							state.autoTicketPrice
								? autoTicketPrice
								: helpers.localeParseFloat(state.ticketPrice),
							true,
						),
					)}
				</div>
			) : null}
			<div className="mt-1 d-flex">
				<div className="form-check">
					<label className="form-check-label">
						<input
							className="form-check-input"
							onChange={handleChange("autoTicketPrice")}
							type="checkbox"
							checked={state.autoTicketPrice}
							disabled={formDisabled}
						/>
						Auto ticket price
					</label>
					<HelpPopover title="Auto ticket price" className="ms-1">
						<p>
							When enabled, your ticket price will be set to the maximum value
							possible while still selling out most games.
						</p>
						<p>
							In the playoffs, ticket prices automatically adjust to account for
							increased demand. That happens regardless of the "auto ticket
							price" setting.
						</p>
					</HelpPopover>
				</div>
				<div className={clsx("form-check ms-4", school && "d-none")}>
					<label className="form-check-label">
						<input
							className="form-check-input"
							onChange={handleChange("adjustForInflation")}
							type="checkbox"
							checked={state.adjustForInflation || state.autoTicketPrice}
							disabled={formDisabled || state.autoTicketPrice}
						/>
						Auto adjust for inflation
					</label>
					<HelpPopover title="Inflation adjustment" className="ms-1">
						When enabled, your ticket price will automatically change whenever
						the salary cap changes.
					</HelpPopover>
				</div>
			</div>
			{canEdit ? (
				<div className="mt-4" style={paddingLeft85}>
					<button
						className="btn btn-large btn-primary"
						disabled={formDisabled || state.saving}
						type="submit"
					>
						Save expense levels
						<br />
						and ticket price
					</button>
				</div>
			) : null}
		</form>
	);
};

const PayrollInfo = ({
	luxuryTaxAmount,
	minPayrollAmount,
	payroll,
	tid,
}: Pick<
	View<"teamFinances">,
	"luxuryTaxAmount" | "minPayrollAmount" | "payroll" | "tid"
>) => {
	const {
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
		luxuryTax,
		minContract,
		minPayroll,
		salaryCap,
		salaryCapType,
	} = useLocal([
		"hardCapAmount",
		"hardCapTids",
		"hardCapUseLuxuryTax",
		"luxuryPayroll",
		"luxuryTax",
		"minContract",
		"minPayroll",
		"salaryCap",
		"salaryCapType",
	]);

	const parts = [
		<>
			{payroll > minPayroll / 1000 ? "above" : "below"} the minimum payroll
			limit (<b>{helpers.formatCurrency(minPayroll / 1000, "M")}</b>
			{minPayrollAmount > 0 ? (
				<>
					,{" "}
					<span className="text-danger">
						projected penalty: {helpers.formatCurrency(minPayrollAmount, "M")}
					</span>
				</>
			) : null}
			)
		</>,
	];

	if (salaryCapType !== "none") {
		parts.push(
			<>
				{payroll > salaryCap / 1000 ? "above" : "below"} the salary cap (
				<b>{helpers.formatCurrency(salaryCap / 1000, "M")}</b>)
			</>,
		);
	}

	const hardCap = hardCapForTid(tid, {
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
	});
	if (Number.isFinite(hardCap)) {
		parts.push(
			<>
				{payroll > hardCap / 1000 ? "above" : "below"} the hard cap (
				<b>{helpers.formatCurrency(hardCap / 1000, "M")}</b>)
			</>,
		);
	}

	if (luxuryTax !== 0) {
		parts.push(
			<>
				{payroll > luxuryPayroll / 1000 ? "above" : "below"} the luxury tax
				limit (<b>{helpers.formatCurrency(luxuryPayroll / 1000, "M")}</b>
				{luxuryTaxAmount > 0 ? (
					<>
						,{" "}
						<span className="text-danger">
							projected penalty: {helpers.formatCurrency(luxuryTaxAmount, "M")}
						</span>
					</>
				) : null}
				)
			</>,
		);
	}

	return (
		<p>
			The current payroll (<b>{helpers.formatCurrency(payroll, "M")}</b>) is{" "}
			{parts.length === 1 ? (
				parts[0]
			) : parts.length <= 2 ? (
				<>
					{parts[0]} and {parts[1]}
				</>
			) : (
				<>
					{parts.slice(0, -1).map((part, i) => (
						<Fragment key={i}>{part}, </Fragment>
					))}
					and {parts.at(-1)}
				</>
			)}
			.{" "}
			{salaryCapType === "hard" ? (
				<HelpPopover title="Payroll Limits">
					<p>
						The salary cap is a hard cap, meaning that you cannot exceed it,
						even when re-signing your own players or making trades. The only
						exception is that you can always sign players to minimum contracts (
						{helpers.formatCurrency(minContract / 1000, "M")}/year), so you are
						never stuck with a team too small to play.
					</p>
					<p>
						Teams with payrolls below the minimum payroll limit will be assessed
						a fine equal to the difference at the end of the season.
					</p>
				</HelpPopover>
			) : salaryCapType === "soft" ? (
				<HelpPopover title="Payroll Limits">
					<p>
						The salary cap is a soft cap, meaning that you can exceed it to
						re-sign your own players, to sign free agents to minimum contracts (
						{helpers.formatCurrency(minContract / 1000, "M")}/year), and when
						making certain trades; however, you cannot exceed the salary cap to
						sign a free agent for more than the minimum.
					</p>
					<p>
						Teams with payrolls below the minimum payroll limit will be assessed
						a fine equal to the difference at the end of the season. Teams with
						payrolls above the luxury tax limit will be assessed a fine equal to{" "}
						{luxuryTax} times the difference at the end of the season.
					</p>
				</HelpPopover>
			) : (
				<HelpPopover title="Payroll Limits">
					<p>
						There is no salary cap, but the minimum payroll and luxury tax
						limits still apply.
					</p>
					<p>
						Teams with payrolls below the minimum payroll limit will be assessed
						a fine equal to the difference at the end of the season. Teams with
						payrolls above the luxury tax limit will be assessed a fine equal to{" "}
						{luxuryTax} times the difference at the end of the season.
					</p>
				</HelpPopover>
			)}
		</p>
	);
};

const highlightZeroNegative = (amount: number) => {
	const formattedValue = helpers.formatCurrency(amount, "M");

	if (amount === 0) {
		return { classNames: "text-body-secondary", value: formattedValue };
	}
	if (amount < 0) {
		return { classNames: "text-danger", value: formattedValue };
	}

	return formattedValue;
};

const signed = (x: number, digits: number, suffix = "") =>
	`${x > 0 ? "+" : ""}${x.toFixed(digits)}${suffix}`;

// A school's NIL budget is set by its athletic director, who grades each
// season (worker collegeLevel/athleticDirector.ts).
const AthleticDirector = ({
	school,
}: {
	school: NonNullable<View<"teamFinances">["school"]>;
}) => {
	const { budget } = useLocal(["budget"]);
	const { adGrades, adMove, baseBudget, nilBudget } = school;
	return (
		<>
			<h2 className="mt-3">Athletic Director</h2>
			<p>
				NIL budget: <b>{helpers.formatCurrency(nilBudget, "M")}</b> (
				{helpers.formatCurrency(baseBudget, "M")} for a program of its prestige,{" "}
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
							{budget ? (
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
								{budget ? (
									<td>
										{row.money === undefined
											? null
											: `${row.money > 0 ? "+" : ""}${helpers.formatCurrency(
													row.money / 1000,
													"M",
												)}`}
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
		</>
	);
};

const TeamFinances = ({
	autoTicketPrice,
	barData,
	contractTotals,
	contracts,
	draftPicks,
	luxuryTaxAmount,
	maxStadiumCapacity,
	minPayrollAmount,
	otherTeamTicketPrices,
	payroll,
	plan,
	salariesSeasons,
	capsBySeason,
	school,
	show,
	t,
	tid,
}: View<"teamFinances">) => {
	useTitleBar({
		title: "Team Finances",
		dropdown: {
			fields: [
				{ key: "team", options: { type: "teams" }, value: tid },
				{
					key: "show",
					label: "Seasons shown",
					options: dropdownOptions.shows,
					value: show,
				},
			],
			view: "teamFinances",
		},
	});

	const {
		budget,
		gameSimInProgress,
		hardCapAmount,
		hardCapTids,
		hardCapUseLuxuryTax,
		luxuryPayroll,
		numGames,
		salaryCap,
		salaryCapType,
		spectator,
		userTid,
	} = useLocal([
		"budget",
		"gameSimInProgress",
		"hardCapAmount",
		"hardCapTids",
		"hardCapUseLuxuryTax",
		"luxuryPayroll",
		"numGames",
		"salaryCap",
		"salaryCapType",
		"spectator",
		"userTid",
	]);

	// The checkbox plan is a private what-if about YOUR cap sheet, so it exists
	// only on the team this device is actually playing. In a multiplayer league
	// everyone runs multi-team mode - every human team sits in userTids - so
	// anything looser would hand you a league-mate's team complete with
	// checkboxes. Every other team, human or not, is a CPU team here: no
	// columns, and the totals are the plain committed money.
	//
	// A school (worker views/teamFinances.ts): its players' NIL deals, the
	// plan on the school this device coaches, and its offers out to recruits
	// count in next season's totals unless unticked, since they come out of
	// the same NIL budget. (Spectator mode is the pros' - a college league
	// with no pro team is one.)
	const canPlan = school ? school.editable : tid === userTid && !spectator;
	const money = school ? "NIL" : "salary";

	// Draft picks share the players' key space, sitting after them, so one set
	// of checkboxes and one totals calculation covers both.
	const pickKey = (j: number) => contracts.length + j;

	// The two checkbox columns, as row keys.
	//
	// PROJECTED salaries start unchecked: the totals are what the team has
	// actually committed, and that has to stay the plain reading of the table.
	// Checking players answers the other question - and one player at a time,
	// because "keep everyone" is rarely the plan. The real question is usually
	// about two or three specific guys, and an all-or-nothing toggle can't ask it.
	//
	// SIGNED salaries start checked, and are held as EXCLUSIONS, so a player
	// arriving in a trade counts without anyone having to tick him. Unchecking
	// takes his real money out of every season he's under contract for, which is
	// how you ask what the books look like without him.
	//
	// The saved plan stores pids and dpids, not row keys - keys are positions in
	// this render's arrays, and a signing or a trade renumbers them.
	const keysFromPlan = () => {
		const droppedPids = new Set(plan?.droppedPids ?? []);
		const keptPids = new Set(plan?.keptPids ?? []);
		const keptDpids = new Set(plan?.keptDpids ?? []);

		const excludedSigned = new Set<number>();
		const projected = new Set<number>();
		for (const [i, p] of contracts.entries()) {
			// (A school's offer counts unless it's been dropped.)
			if (p.offered) {
				if (!droppedPids.has(p.pid)) {
					projected.add(i);
				}
				continue;
			}
			if (droppedPids.has(p.pid)) {
				excludedSigned.add(i);
			}
			if (keptPids.has(p.pid)) {
				projected.add(i);
			}
		}
		for (const [j, dp] of draftPicks.entries()) {
			if (keptDpids.has(dp.dpid)) {
				projected.add(pickKey(j));
			}
		}
		return { excludedSigned, projected };
	};

	const [keys, setKeys] = useState(keysFromPlan);

	// Re-read the saved plan when the ROWS change - a different team from the
	// dropdown, or a trade/signing that renumbers them. Deliberately not when
	// `plan` itself changes: our own writes come back through that prop a beat
	// after the click, and until they do it still holds the pre-click plan, so
	// following it would undo every tick as you made it.
	const rowsKey = `${tid}|${contracts.map((p) => p.pid).join(",")}|${draftPicks
		.map((dp) => dp.dpid)
		.join(",")}`;
	const [prevRowsKey, setPrevRowsKey] = useState(rowsKey);
	if (rowsKey !== prevRowsKey) {
		setPrevRowsKey(rowsKey);
		setKeys(keysFromPlan());
	}

	const projectedKeys: ReadonlySet<number> = keys.projected;
	const excludedSignedKeys: ReadonlySet<number> = keys.excludedSigned;

	// One write per click. Cosmetic state, so it's fire-and-forget: the table
	// already shows the new totals, and a failed save costs a re-tick.
	const save = (next: {
		excludedSigned: Set<number>;
		projected: Set<number>;
	}) => {
		setKeys(next);
		const droppedPids: number[] = [];
		const keptPids: number[] = [];
		const keptDpids: number[] = [];
		for (const [i, p] of contracts.entries()) {
			if (p.offered) {
				if (!next.projected.has(i)) {
					droppedPids.push(p.pid);
				}
				continue;
			}
			if (next.excludedSigned.has(i)) {
				droppedPids.push(p.pid);
			}
			if (next.projected.has(i)) {
				keptPids.push(p.pid);
			}
		}
		for (const [j, dp] of draftPicks.entries()) {
			if (next.projected.has(pickKey(j))) {
				keptDpids.push(dp.dpid);
			}
		}
		toWorker("main", "setTeamFinancesPlan", {
			tid,
			droppedPids,
			keptPids,
			keptDpids,
		}).catch(() => {
			// Cosmetic - nothing to recover, and an error toast for a checkbox
			// would be worse than the lost preference.
		});
	};

	// Picks have no signed money, so they get no checkbox in that column.
	const signedKeys = contracts
		.map((p, i) => ({ p, i }))
		.filter(({ p }) => p.amounts.some((x) => x !== undefined))
		.map(({ i }) => i);

	const allSigned = signedKeys.every((key) => !excludedSignedKeys.has(key));

	const toggleAllSigned = () => {
		save({
			excludedSigned: allSigned ? new Set(signedKeys) : new Set(),
			projected: new Set(projectedKeys),
		});
	};

	const toggleOneSigned = (key: number) => {
		const next = new Set(excludedSignedKeys);
		if (next.has(key)) {
			next.delete(key);
		} else {
			next.add(key);
		}
		save({ excludedSigned: next, projected: new Set(projectedKeys) });
	};

	// Who even has a projection to include - a player signed through the last
	// column has nothing to check. Every pick has one by construction.
	const projectableKeys = [
		...contracts
			.map((p, i) => ({ p, i }))
			.filter(
				({ p }) =>
					!p.released &&
					(p.amountsProjected ?? []).some((x) => x !== undefined),
			)
			.map(({ i }) => i),
		...draftPicks.map((_, j) => pickKey(j)),
	];

	const allProjected =
		projectableKeys.length > 0 &&
		projectableKeys.every((key) => projectedKeys.has(key));

	const toggleAll = () => {
		save({
			excludedSigned: new Set(excludedSignedKeys),
			projected: allProjected ? new Set() : new Set(projectableKeys),
		});
	};

	const toggleOne = (key: number) => {
		const next = new Set(projectedKeys);
		if (next.has(key)) {
			next.delete(key);
		} else {
			next.add(key);
		}
		save({ excludedSigned: new Set(excludedSignedKeys), projected: next });
	};

	// The two checkbox columns lead the table, so dropping them is a slice off
	// the front of every row, header and footer alike.
	const PLAN_COLS = 2;
	const dropPlanCols = <T,>(row: T[]): T[] =>
		canPlan ? row : row.slice(PLAN_COLS);

	const cols: Col[] = dropPlanCols([
		{
			title: "",
			desc: `Count this player's signed ${money} in the totals`,
			noSearch: true,
			sortSequence: [],
			width: "1%",
			titleReact: (
				<input
					type="checkbox"
					className="form-check-input m-0"
					checked={allSigned}
					disabled={signedKeys.length === 0}
					title={`Include every signed ${money}`}
					onChange={toggleAllSigned}
				/>
			),
		},
		{
			title: "",
			desc: `Count this player's projected ${money} in the totals`,
			noSearch: true,
			sortSequence: [],
			width: "1%",
			titleReact: (
				<input
					type="checkbox"
					className="form-check-input m-0"
					checked={allProjected}
					disabled={projectableKeys.length === 0}
					title={`Include every projected ${money}`}
					onChange={toggleAll}
				/>
			),
		},
		...(school
			? getCols(["Pos", "Name", "Cap%"], {
					"Cap%": { title: "NIL%", desc: "Percentage of NIL Budget" },
				})
			: getCols(["Pos", "Name", "Cap%", "Contract Value"])),
		...salariesSeasons.map((season): Col => ({
			title: String(season),
			sortSequence: ["desc", "asc"],
			sortType: "number",
		})),
	]);

	const playerRows = contracts.map((p, i) => {
		const projectable = projectableKeys.includes(i);
		const signed = signedKeys.includes(i);
		const signedCounts = signed && !excludedSignedKeys.has(i);
		const projectedCounts = projectedKeys.has(i);
		const data: DataTableRow["data"] = [
			signed
				? {
						value: (
							<input
								type="checkbox"
								className="form-check-input m-0"
								checked={signedCounts}
								title={`Count ${p.firstName} ${p.lastName}'s signed ${money} in the totals`}
								onChange={() => toggleOneSigned(i)}
							/>
						),
						sortValue: signedCounts ? 1 : 0,
						searchValue: "",
					}
				: null,
			projectable
				? {
						value: (
							<input
								type="checkbox"
								className="form-check-input m-0"
								checked={projectedKeys.has(i)}
								title={`Count ${p.firstName} ${p.lastName}'s projected ${money} in the totals`}
								onChange={() => toggleOne(i)}
							/>
						),
						sortValue: projectedKeys.has(i) ? 1 : 0,
						searchValue: "",
					}
				: null,
			p.pos,
			wrappedPlayerNameLabels({
				injury: p.injury,
				jerseyNumber: p.jerseyNumber,
				pid: p.pid,
				skills: p.skills,
				style: { fontStyle: p.released ? "italic" : "normal" },
				defaultWatch: p.watch,
				firstName: p.firstName,
				firstNameShort: p.firstNameShort,
				lastName: p.lastName,
			}),
			p.capPct.toFixed(1),
			...(school ? [] : [contractValueCell(p.contractValue)]),
		];

		// Loop through the salaries for the next five years for this player.
		for (let j = 0; j < salariesSeasons.length; j++) {
			const amount = p.amounts[j];
			if (amount !== undefined) {
				const formattedAmount = helpers.formatCurrency(amount, "M");
				// Struck through when he's unchecked, so a total that no longer adds
				// up down the column says which money it left out.
				const classNames = signedCounts
					? undefined
					: "text-body-secondary text-decoration-line-through";

				if (p.released) {
					data.push({
						classNames,
						value: <i>{formattedAmount}</i>,
						sortValue: amount,
						searchValue: formattedAmount,
					});
				} else {
					data.push({
						classNames,
						value: formattedAmount,
						sortValue: amount,
						searchValue: formattedAmount,
					});
				}
			} else {
				// Past the end of his deal: what keeping him would cost. Muted and
				// asterisked so it never reads as money already committed - until
				// he's checked in, when it stops being hypothetical and starts being
				// the plan, and reads like the rest of the money on the books.
				const projected = p.amountsProjected?.[j];
				if (projected !== undefined) {
					const formattedAmount = helpers.formatCurrency(projected, "M");
					data.push({
						classNames: projectedCounts ? "fw-bold" : "text-body-secondary",
						value: `${formattedAmount}*`,
						sortValue: projected,
						searchValue: formattedAmount,
						title: p.offered
							? `Offered to ${p.firstName} ${p.lastName} for ${salariesSeasons[j]}`
							: projectedCounts
								? `Planning to keep ${p.firstName} ${p.lastName} at this projected price in ${salariesSeasons[j]}`
								: `Projected: ${p.firstName} ${p.lastName} is not under contract in ${salariesSeasons[j]}`,
					});
				} else {
					data.push(null);
				}
			}
		}

		return {
			key: i, // Can't be pid because a player will appear twice if he is cut and re-signed
			data: dropPlanCols(data),
		};
	});

	// The picks the team owns, at the money the slot pays.
	//
	// A pick is all but committed - the salary is fixed by where it lands - but
	// it isn't signed, so it reads like the projected columns above: muted,
	// asterisked, and out of the totals until it's checked in. Before the draft
	// order exists the slot is the Draft Picks page's projection, which is said
	// plainly rather than presented as a number the team can count on.
	const pickRows = draftPicks.map((dp, j) => {
		const key = pickKey(j);
		const counted = projectedKeys.has(key);
		const known = dp.pick > 0;
		// A pick acquired in a trade says whose it was, the way the Draft Picks
		// page does - "2028 1st round" alone is ambiguous once a team holds two.
		const via = dp.originalTid !== tid ? ` (via ${dp.originalAbbrev})` : "";
		const label = `${dp.season} ${helpers.ordinal(dp.round)} round${via}`;
		const where =
			dp.slot === undefined
				? "slot unknown"
				: `pick ${dp.slot}${known ? "" : " projected"}`;

		const data: DataTableRow["data"] = [
			// Nothing is signed for a pick, so the signed column is blank for it.
			null,
			{
				value: (
					<input
						type="checkbox"
						className="form-check-input m-0"
						checked={projectedKeys.has(key)}
						title={`Count the ${label} pick's slot salary in the totals`}
						onChange={() => toggleOne(key)}
					/>
				),
				sortValue: projectedKeys.has(key) ? 1 : 0,
				searchValue: "",
			},
			{
				value: <span className="text-body-secondary">PICK</span>,
				sortValue: "PICK",
				searchValue: "PICK",
			},
			{
				value: (
					<a
						href={helpers.leagueUrl([
							"draft_picks",
							helpers.getTeamUrlPart(tid),
						])}
					>
						{label}
					</a>
				),
				sortValue: `${dp.season}-${dp.round}`,
				searchValue: `${label} ${dp.originalAbbrev}`,
			},
			{
				value: dp.capPct.toFixed(1),
				sortValue: dp.capPct,
				searchValue: dp.capPct.toFixed(1),
			},
			// Contract Value: a pick hasn't produced anything yet, so there is
			// nothing to price. Kept as a cell so this row still lines up with the
			// player rows above it.
			null,
		];

		for (let i = 0; i < salariesSeasons.length; i++) {
			const amount = dp.amounts[i];
			if (amount === undefined) {
				data.push(null);
				continue;
			}
			const formatted = helpers.formatCurrency(amount, "M");
			data.push({
				classNames: counted ? "fw-bold" : "text-body-secondary",
				value: `${formatted}*`,
				sortValue: amount,
				searchValue: formatted,
				title: counted
					? `Counting the ${label} pick at rookie scale for ${where}`
					: `Rookie scale for ${where}`,
			});
		}

		return { key, data: dropPlanCols(data) };
	});

	const rows = [...playerRows, ...pickRows];

	// Projected salaries live alongside the committed ones rather than replacing
	// them, so checking a player adds his to the totals without the table having
	// to be rebuilt.
	const projectedTotals = salariesSeasons.map(
		(_, i) =>
			contracts.reduce(
				(sum, p, key) =>
					sum +
					(p.released || !projectedKeys.has(key)
						? 0
						: (p.amountsProjected?.[i] ?? 0)),
				0,
			) +
			draftPicks.reduce(
				(sum, dp, j) =>
					sum + (projectedKeys.has(pickKey(j)) ? (dp.amounts[i] ?? 0) : 0),
				0,
			),
	);
	// contractTotals is the worker's sum of every committed amount, so taking
	// the unchecked players back out of it keeps the default totals bit-identical
	// to what the page has always shown.
	const excludedSignedTotals = salariesSeasons.map((_, i) =>
		contracts.reduce(
			(sum, p, key) =>
				sum + (excludedSignedKeys.has(key) ? (p.amounts[i] ?? 0) : 0),
			0,
		),
	);
	const totals = contractTotals.map(
		(amount, i) =>
			amount - (excludedSignedTotals[i] ?? 0) + (projectedTotals[i] ?? 0),
	);

	// Each column is measured against ITS season's cap, not today's - scheduled
	// events step the cap up every year in a real-players league, so a column
	// five seasons out judged against the current cap is badly wrong.
	const capsFor = (i: number) =>
		capsBySeason?.[i] ?? {
			salaryCap,
			luxuryPayroll,
			hardCapAmount,
			hardCapTids,
			hardCapUseLuxuryTax,
		};
	const hardCapFor = (i: number) => {
		const caps = capsFor(i);
		return hardCapForTid(tid, {
			hardCapAmount: caps.hardCapAmount,
			hardCapTids: caps.hardCapTids,
			hardCapUseLuxuryTax: caps.hardCapUseLuxuryTax,
			luxuryPayroll: caps.luxuryPayroll,
		});
	};
	const anyHardCap = totals.some((_, i) => Number.isFinite(hardCapFor(i)));

	// Marks the totals as carrying money nobody has signed for.
	const star = projectedKeys.size > 0 ? "*" : "";

	// Label cells sit in the Name column, so the leading padding shrinks with the
	// table. The trailing blanks cover Cap% and Contract Value - without one per
	// column the season totals slide left out of their headers.
	const footerLead = (label: string) =>
		dropPlanCols(["", "", "", label, "", ...(school ? [] : [""])]);

	const footer = school
		? [
				{
					data: footerLead(`Totals${star}`).concat(
						// @ts-expect-error
						totals.map((amount) => highlightZeroNegative(amount)),
					),
				},
				{
					data: footerLead(`Under Budget${star}`).concat(
						// @ts-expect-error
						totals.map((amount) =>
							highlightZeroNegative(school.nilBudget - amount),
						),
					),
				},
			]
		: [
				{
					data: footerLead(`Totals${star}`).concat(
						// @ts-expect-error
						totals.map((amount) => highlightZeroNegative(amount)),
					),
				},
				...(anyHardCap
					? [
							{
								data: footerLead(`Hard Cap Space${star}`).concat(
									// @ts-expect-error
									totals.map((amount, i) => {
										const hardCap = hardCapFor(i);
										return Number.isFinite(hardCap)
											? highlightZeroNegative(hardCap / 1000 - amount)
											: null;
									}),
								),
							},
						]
					: []),
				{
					data:
						salaryCapType === "none"
							? footerLead(`Under Luxury Tax${star}`).concat(
									// @ts-expect-error
									totals.map((amount, i) =>
										highlightZeroNegative(
											capsFor(i).luxuryPayroll / 1000 - amount,
										),
									),
								)
							: footerLead(`Free Cap Space${star}`).concat(
									// @ts-expect-error
									totals.map((amount, i) =>
										highlightZeroNegative(capsFor(i).salaryCap / 1000 - amount),
									),
								),
				},
			];

	// This happens for expansion teams before they have a TeamSeason
	const noSeasonData = barData.length === 0;

	type Row = (typeof barData)[number];
	const classNameOverride = (row: Row) =>
		row.champ ? "bar-graph-4" : undefined;
	const champSuffix = (row: Row) =>
		row.champ ? (school ? ", won national title" : ", won championship") : "";

	return (
		<>
			<MoreLinks type="team" page="team_finances" tid={tid} />

			{school ? (
				<p>
					This season's NIL payroll is{" "}
					<b>{helpers.formatCurrency(payroll, "M")}</b>. Next season's NIL so
					far (<b>{helpers.formatCurrency(school.committed, "M")}</b>) is{" "}
					{school.committed > school.nilBudget ? "above" : "below"} the NIL
					budget (<b>{helpers.formatCurrency(school.nilBudget, "M")}</b>).
				</p>
			) : (
				<>
					<PayrollInfo
						luxuryTaxAmount={luxuryTaxAmount}
						minPayrollAmount={minPayrollAmount}
						payroll={payroll}
						tid={tid}
					/>

					<SalaryCapInfo className="mb-3" tid={tid} />
				</>
			)}

			<h2>{school ? "Player NIL" : "Player Salaries"}</h2>

			{school ? (
				<p>
					You can let players go on the{" "}
					<a href={helpers.leagueUrl(["negotiation", "college"])}>
						Stay or Leave
					</a>{" "}
					page. NIL marked <span className="text-body-secondary">*</span> is
					projected or offered, not signed: a returning player's ask for next
					season, or an offer to a recruit.
					{canPlan
						? " The first column counts signed NIL in the totals, the second counts projected."
						: null}
				</p>
			) : (
				<p>
					You can release players from{" "}
					<a href={helpers.leagueUrl(["roster"])}>your roster</a>. Released
					players who are still owed money are <i>shown in italics</i>. Salaries
					marked <span className="text-body-secondary">*</span> are projected,
					not signed: a player's next contract, or what a draft pick's slot
					pays.
					{canPlan
						? " The first column counts signed salary in the totals, the second counts projected."
						: null}
				</p>
			)}

			<DataTable
				cols={cols}
				defaultSort={[canPlan ? 5 : 3, "desc"]}
				name={
					school
						? canPlan
							? "TeamFinancesSchoolPlan"
							: "TeamFinancesSchool"
						: canPlan
							? "TeamFinances"
							: "TeamFinancesOtherTeam"
				}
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
							ylim={[0, school ? school.numGames : numGames]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>
						{school ? (
							"Prestige"
						) : (
							<>
								Hype{" "}
								<HelpPopover title="Hype">
									"Hype" refers to fans' interest in your team. If your team is
									winning or improving, then hype increases; if your team is
									losing or stagnating, then hype decreases. Hype influences
									attendance, various revenue sources such as merchandising, and
									the attitude players have towards your organization.
								</HelpPopover>
							</>
						)}
					</h3>
					<div id="bar-graph-hype" className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["hype"]}
							tooltip={(row) =>
								`${row.season}: ${
									school ? Math.round(row.hype * 100) : row.hype.toFixed(2)
								}${champSuffix(row)}`
							}
							ylim={[0, 1]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>Region Population</h3>
					<div id="bar-graph-pop" className="bar-graph-small">
						<BarGraph
							data={barData}
							y={["pop"]}
							tooltip={(row) =>
								`${row.season}: ${row.pop.toFixed(1)}M${champSuffix(row)}`
							}
							ylim={[0, school ? 5 : 20]}
							classNameOverride={classNameOverride}
						/>
					</div>
					<br />
					<br />
					<h3>Average Attendance</h3>
					<div id="bar-graph-att" className="bar-graph-small">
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
				{budget && !noSeasonData ? (
					<div className="col-lg-4 col-md-3 col-sm-3 mb-3">
						<h3>Revenue</h3>
						<div id="bar-graph-revenue" className="bar-graph-large">
							<BarGraph
								data={barData}
								y={
									school
										? [
												"revenuesMedia",
												"revenuesDonations",
												"revenuesTicket",
												"revenuesTourney",
											]
										: [
												"revenuesNationalTv",
												"revenuesLocalTv",
												"revenuesTicket",
												"revenuesSponsor",
												"revenuesMerch",
												"revenuesLuxuryTaxShare",
											]
								}
								tooltip={(row, y) => {
									const text: Record<string, string> = {
										revenuesMedia: "conference media revenue",
										revenuesDonations: "booster and sponsor revenue",
										revenuesTourney: "tournament revenue",
										revenuesNationalTv: "national TV revenue",
										revenuesLocalTv: "local TV revenue",
										revenuesTicket: "ticket revenue",
										revenuesSponsor: "corporate sponsorship revenue",
										revenuesMerch: "merchandising revenue",
										revenuesLuxuryTaxShare: "luxury tax share revenue",
									};

									return `${row.season} ${text[y]}: ${helpers.formatCurrency(
										row[y] / 1000,
										"M",
										1,
									)}`;
								}}
							/>
						</div>
						<br />
						<br />
						<h3>Expenses</h3>
						<div id="bar-graph-expenses" className="bar-graph-large">
							<BarGraph
								data={barData}
								y={[
									school ? "expensesNil" : "expensesSalary",
									"expensesScouting",
									"expensesCoaching",
									"expensesHealth",
									"expensesFacilities",
									...(school
										? []
										: (["expensesMinTax", "expensesLuxuryTax"] as const)),
								]}
								tooltip={(row, y) => {
									const text: Record<string, string> = {
										expensesNil: "NIL",
										expensesSalary: "player salaries",
										expensesScouting: "scouting",
										expensesCoaching: "coaching",
										expensesHealth: "health",
										expensesFacilities: "facilities",
										expensesMinTax: "minimum payroll tax",
										expensesLuxuryTax: "luxury tax",
									};

									return `${row.season} ${text[y]}: ${helpers.formatCurrency(
										row[y] / 1000,
										"M",
										1,
									)}`;
								}}
							/>
						</div>
						<br />
						<br />
						<h3>Cash (cumulative)</h3>
						<div id="bar-graph-cash" className="bar-graph-medium">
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
				{budget ? (
					<div className="col-lg-5 col-md-6 col-sm-7">
						<FinancesForm
							key={tid}
							autoTicketPrice={autoTicketPrice}
							gameSimInProgress={gameSimInProgress}
							otherTeamTicketPrices={otherTeamTicketPrices}
							school={school}
							t={t}
							tid={tid}
						/>
					</div>
				) : null}
			</div>

			{school ? <AthleticDirector school={school} /> : null}

			{/* Last, not first. It explains the gaps further up the page, and read
			    before them it was just a red paragraph in the way of the salaries. */}
			{budget ? null : (
				<p className="text-danger mt-3">
					The budget is disabled in this league, so most of the information
					usually shown here is hidden. You can change the budget setting in{" "}
					<a href={helpers.leagueUrl(["god_mode"])}>God Mode</a>.
				</p>
			)}
		</>
	);
};

export default TeamFinances;
