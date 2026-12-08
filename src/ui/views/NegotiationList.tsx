import { useState } from "react";
import { DataTable } from "../components/DataTable/index.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { wrappedMood } from "../components/Mood.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedCurrency } from "../components/wrappedCurrency.ts";
import { wrappedSafeHtml } from "../components/SafeHtml.tsx";
import { NegotiateButtons } from "../components/NegotiateButtons.tsx";
import { RosterComposition } from "../components/RosterComposition.tsx";
import { RosterSalarySummary } from "../components/RosterSalarySummary.tsx";
import { SalaryCapInfo } from "../components/SalaryCapInfo.tsx";
import {
	NegotiationModal,
	useNegotiationModal,
	type CollegeNegotiation,
} from "../components/NegotiationModal.tsx";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { useLocal } from "../util/local.ts";
import clsx from "clsx";
import { showUndoNotification } from "../components/UndoNotification.tsx";
import { draftPct } from "../../common/college.ts";
import type { CollegeStayAction } from "../../worker/core/collegeLevel/stay.ts";

const showReleaseUndo = ({
	name,
	undoKey,
}: {
	name: string;
	undoKey: number;
}) => {
	showUndoNotification({
		actionName: "release",
		undoKey,
		title: `Released ${name}`,
	});
};

// The college level's Stay or Leave (collegeLevel/stay.ts): re-signing the
// school you coach's returning players for next season's NIL.
type CollegeProps = Extract<View<"negotiationList">, { college: true }>;
type CollegeRow = CollegeProps["players"][number];

const stayAct = async (action: CollegeStayAction) => {
	const result = await toWorker("main", "collegeStayAction", action);
	if (result.error) {
		showNotification({ type: "error", text: result.error });
	}
	return result;
};

// A draft stock, short for the table: "Late 1st".
const STOCK_SHORT: Record<string, string> = {
	"top 5": "Top 5",
	lottery: "Lottery",
	"mid first round": "Mid 1st",
	"late first round": "Late 1st",
	"early second round": "Early 2nd",
	"late second round": "Late 2nd",
	"late rounds": "Late rds",
	undrafted: "Undrafted",
};

// Where he stands (one decision, as a re-sign: Alex, 2026-12-08).
const stockLine = (draft: NonNullable<CollegeRow["stay"]["draft"]>) =>
	`Going pro, projected ${
		draft.stock === "undrafted"
			? "to go undrafted"
			: `${draft.stock} (pick ${draft.pick})`
	}`;

// The negotiation window for one returning player: one-year NIL deals, each
// with his odds of coming back at it.
const collegeDeal = (
	row: CollegeRow,
	props: CollegeProps,
	season: number,
): CollegeNegotiation => {
	const school = props.school!;
	const room = props.capSpace * 1000;
	// (An offer he's still mulling is NIL you get back.)
	const pending = row.stay.status === "offered" ? (row.stay.offer ?? 0) : 0;
	return {
		p: row,
		colors: school.colors,
		school: { abbrev: school.abbrev, signText: `return to ${school.region}` },
		kind: row.stay.draft ? (
			<>
				{stockLine(row.stay.draft)}
				<HelpPopover className="ms-1">
					<b>
						If you don't come to an agreement here, {row.name} will enter the
						draft.
					</b>
				</HelpPopover>
			</>
		) : (
			<>
				Re-signing
				<HelpPopover className="ms-1">
					<b>
						If you don't come to an agreement here, {row.name} will enter the
						transfer portal.
					</b>{" "}
					He'll then be free to sign with any school.
				</HelpPopover>
			</>
		),
		nil: { budget: school.nilBudget, committed: props.payroll * 1000 },
		options: row.stay.willingAt.map(({ nil, pct }) => {
			const offered = row.stay.status === "offered" && nil === row.stay.offer;
			return {
				amount: nil,
				text: `/year for 1 year (through ${season + 1}), ${pct}% odds he comes back`,
				highlight:
					offered ||
					(nil === row.stay.willingAt[0]!.nil && row.stay.status !== "offered"),
				disabledReason:
					nil > room + pending
						? "Not enough NIL left"
						: offered ||
							  (row.stay.status === "no" && nil <= (row.stay.offer ?? 0))
							? ""
							: undefined,
				label: offered ? "Offered" : "Sign",
				onClick: async () =>
					!(await stayAct({ type: "pay", pid: row.pid, nil })).error,
			};
		}),
	};
};

const NegotiationList = (props: View<"negotiationList">) => {
	const {
		capSpace,
		draftPickAutoContract,
		numRosterSpots,
		payroll,
		players,
		stats,
		sumContracts,
		userPlayers,
	} = props;
	const college = "college" in props ? props : undefined;
	const { challengeNoRatings, minContract, salaryCapType, spectator, season } =
		useLocal([
			"challengeNoRatings",
			"minContract",
			"salaryCapType",
			"spectator",
			"season",
		]);

	const rookiesNeedSigning =
		!college && (salaryCapType === "hard" || !draftPickAutoContract);

	const title = college
		? "Stay or Leave"
		: rookiesNeedSigning
			? "Rookies and Expiring Contracts"
			: "Re-sign Players";

	useTitleBar({ title });

	const negotiationModal = useNegotiationModal();
	const [collegePid, setCollegePid] = useState<number | undefined>();

	// (Spectating the pros: the school you coach is still yours.)
	if (spectator && !college) {
		return <p>The AI will handle re-signing players in spectator mode.</p>;
	}

	if (college && !college.school) {
		return (
			<p>
				<a href={helpers.leagueUrl(["new_team", "college"])}>
					Pick the school you coach
				</a>
				.
			</p>
		);
	}
	if (college && !college.open) {
		return (
			<>
				<MoreLinks type="recruiting" page="negotiation" />
				{college.portalOpen ? (
					<p>
						The{" "}
						<a href={helpers.leagueUrl(["free_agents", "college"])}>
							transfer portal
						</a>{" "}
						is open.
					</p>
				) : (
					<p>
						Opens after the NBA Finals. Till then, your{" "}
						<a
							href={helpers.leagueUrl([
								"roster",
								`${college.school.abbrev}_${college.school.tid}`,
							])}
						>
							roster
						</a>{" "}
						shows each player's odds of coming back.
					</p>
				)}
			</>
		);
	}

	// (Players going pro are the college level's rookies: blue, and left out
	// of Re-sign all.)
	const hasDeclared = !!college && college.players.some((p) => p.stay.declared);

	const colKeys = [
		"Name",
		"Pos",
		"Age",
		"Ovr",
		"Pot",
		...stats.map((stat) => `stat:${stat}`),
		"Acquired",
		"Mood",
		...(hasDeclared ? ["Draft"] : []),
		"Old Salary",
		"Asking For",
		"Exp",
		"Actions",
	];
	// (Stay or Leave on a phone: his mood, ask and the buttons first.)
	const PHONE_FIRST = ["Name", "Mood", "Draft", "Asking For", "Exp", "Actions"];
	const colOrder =
		college && window.mobile
			? [
					...PHONE_FIRST.map((key) => colKeys.indexOf(key)).filter(
						(i) => i >= 0,
					),
					...colKeys
						.map((key, i) => (PHONE_FIRST.includes(key) ? -1 : i))
						.filter((i) => i >= 0),
				]
			: undefined;
	const allCols = getCols(colKeys, {
		Actions: {
			width: "1px",
		},
		...(college
			? {
					"Old Salary": { title: "Old NIL", desc: "NIL this season" },
					"Asking For": { desc: "NIL for next season" },
					Draft: {
						desc: "Going pro, and his projected draft stock",
						sortSequence: ["asc", "desc"],
						sortType: "number",
						align: "left",
					},
					Exp: {
						title: "Yr",
						desc: "Class next season",
						sortType: undefined,
					},
				}
			: {}),
	});
	const cols = colOrder ? colOrder.map((i) => allCols[i]!) : allCols;

	const collegeActions = (p: CollegeRow) => {
		const { status } = p.stay;
		if (status === "yes") {
			return (
				<span className="text-success fw-bold text-nowrap">
					Signed ({helpers.formatCurrency((p.stay.offer ?? 0) / 1000, "M")})
				</span>
			);
		}
		const negotiate = () => setCollegePid(p.pid);
		if (status === undefined) {
			return (
				<>
					<NegotiateButtons
						capSpace={capSpace}
						minContract={0}
						onNegotiate={negotiate}
						onSign={() =>
							stayAct({
								type: "pay",
								pid: p.pid,
								nil: p.mood.user.contractAmount,
							})
						}
						spectator={false}
						p={p}
						willingToNegotiate
					/>
					{p.stay.draft ? null : (
						<button
							type="button"
							className="btn btn-light-bordered btn-xs"
							onClick={() => void stayAct({ type: "walk", pid: p.pid })}
						>
							Release
						</button>
					)}
				</>
			);
		}
		return (
			<>
				{status === "no" ? "Refuses!" : null}
				{status === "walk" ? (
					<span className="text-body-secondary">Released</span>
				) : null}
				{status === "offered" ? (
					<span className="text-body-secondary text-nowrap">
						Offered{" "}
						{helpers.formatCurrency(
							(p.stay.offer ?? p.mood.user.contractAmount) / 1000,
							"M",
						)}
					</span>
				) : null}
				<button
					type="button"
					className="btn btn-light-bordered btn-xs"
					onClick={negotiate}
				>
					Negotiate
				</button>
			</>
		);
	};

	const rowsInColOrder: DataTableRow<"player">[] = players.map((p) => {
		const collegeRow = college ? (p as CollegeRow) : undefined;
		const negotiateButtons = (
			<NegotiateButtons
				canGoOverCap={salaryCapType === "none" || salaryCapType === "soft"}
				capSpace={capSpace}
				minContract={minContract}
				onNegotiate={async () => {
					await negotiationModal.negotiate(p.pid);
				}}
				spectator={spectator}
				p={p}
				willingToNegotiate={p.mood.user.willing}
			/>
		);

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			data: [
				wrappedPlayerNameLabels({
					pid: p.pid,
					injury: p.injury,
					jerseyNumber: p.jerseyNumber,
					skills: p.ratings.skills,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
				}),
				p.ratings.pos,
				p.age,
				!challengeNoRatings ? p.ratings.ovr : null,
				!challengeNoRatings ? p.ratings.pot : null,
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
				{
					...wrappedSafeHtml(p.latestTransaction),
					sortValue: p.latestTransactionSeason,
				},
				wrappedMood({
					defaultType: "user",
					maxWidth: true,
					p,
					school: college
						? {
								abbrev: college.school!.abbrev,
								signText: `return to ${college.school!.region}`,
							}
						: undefined,
				}),
				...(hasDeclared
					? [
							collegeRow?.stay.draft
								? {
										value: (
											<a
												className="text-nowrap"
												href={helpers.leagueUrl(["draft_scouting", season])}
												title={`${stockLine(collegeRow.stay.draft)}. ${draftPct(collegeRow.stay.draft.chance)}% to go.`}
											>
												Going pro{" "}
												<span className="text-body-secondary">
													{STOCK_SHORT[collegeRow.stay.draft.stock] ??
														collegeRow.stay.draft.stock}
												</span>
											</a>
										),
										sortValue: collegeRow.stay.draft.pick,
										searchValue: `Going pro ${collegeRow.stay.draft.stock}`,
									}
								: null,
						]
					: []),
				// Players who have never been paid have no previous salary
				p.lastSalary === undefined
					? {
							value: null,
							classNames: "text-body-secondary",
						}
					: {
							...wrappedCurrency(p.lastSalary, "M"),
							classNames: "text-body-secondary",
						},
				wrappedCurrency(p.mood.user.contractAmount / 1000, "M"),
				collegeRow ? collegeRow.stay.year : p.contract.exp,
				collegeRow
					? {
							value: collegeActions(collegeRow),
							classNames: "d-flex align-items-center gap-2",
							searchValue: collegeRow.stay.status ?? "Negotiate Sign Release",
							sortValue: collegeRow.stay.status ?? "Negotiate Sign Release",
						}
					: {
							value: (
								<>
									{negotiateButtons}
									<button
										type="button"
										className={clsx(
											"btn btn-light-bordered btn-xs",
											p.mood.user.willing ? undefined : "ms-auto",
										)}
										onClick={async () => {
											const undoKey = await toWorker(
												"main",
												"cancelContractNegotiation",
												p.pid,
											);
											showReleaseUndo({
												name: `${p.firstName} ${p.lastName}`,
												undoKey,
											});
										}}
									>
										Release
									</button>
								</>
							),
							classNames: "d-flex align-items-center gap-2",
							searchValue: p.mood.user.willing
								? "Negotiate Sign Release"
								: "Refuses! Release",
							sortValue: undefined,
						},
			],
			classNames: {
				"table-info": collegeRow
					? collegeRow.stay.declared &&
						(collegeRow.stay.status === undefined ||
							collegeRow.stay.status === "offered")
					: p.contract.rookie,
				"table-success": collegeRow?.stay.status === "yes",
			},
		};
	});

	const rows = colOrder
		? rowsInColOrder.map((row) => ({
				...row,
				data: colOrder.map((i) => row.data[i]),
			}))
		: rowsInColOrder;

	const hasRookies = players.some((p) => p.contract.rookie);

	// reSignAll skips players who are not willing to sign, so they shouldn't count towards cap space or the number signed
	// (Stay or Leave: everyone not yet answered, but those going pro.)
	const signablePlayers: (typeof players)[number][] = college
		? college.players.filter(
				(p) => p.stay.status === undefined && !p.stay.draft,
			)
		: players.filter((p) => p.mood.user.willing);
	const signableRookies = signablePlayers.filter((p) => p.contract.rookie);

	let sumSignableContracts = 0;
	for (const p of signablePlayers) {
		sumSignableContracts += p.mood.user.contractAmount;
	}
	sumSignableContracts /= 1000;

	let sumRookieContracts = 0;
	for (const p of signableRookies) {
		sumRookieContracts += p.mood.user.contractAmount;
	}
	sumRookieContracts /= 1000;

	// Only check cap space for hard cap, since in a soft cap you can go over the cap to re-sign your own players
	// (A school can't spend NIL it doesn't have.)
	const overCapAll =
		(college || salaryCapType === "hard") && sumSignableContracts > capSpace;
	const overCapRookies =
		salaryCapType === "hard" &&
		signableRookies.length > 0 &&
		sumRookieContracts > capSpace;

	const overCapText = overCapRookies
		? "You don't have enough cap space to sign all your players or all your rookies."
		: overCapAll
			? college
				? "You don't have enough NIL to sign all your players."
				: "You don't have enough cap space to sign all your players."
			: undefined;

	const signAll = async (
		playersToSign: (typeof players)[number][],
		undoText: string,
	) => {
		if (college) {
			const result = await stayAct({ type: "payAll" });
			if (!result.error) {
				showNotification({
					type: "success",
					text: `Re-signed ${result.agreed ?? 0} ${helpers.plural("player", result.agreed ?? 0)}${result.refused ? `, ${result.refused} refused` : ""}.`,
				});
			}
			return;
		}

		const response = await toWorker("main", "reSignAll", playersToSign);

		if (typeof response === "string") {
			showNotification({
				type: "error",
				text: response,
			});
		} else {
			showUndoNotification({
				actionName: "signings",
				undoKey: response,
				title: undoText,
			});
		}
	};

	const collegeRow = college?.players.find((p) => p.pid === collegePid);

	return (
		<>
			{college ? (
				<MoreLinks type="recruiting" page="negotiation" />
			) : (
				<p>
					More:{" "}
					<a href={helpers.leagueUrl(["upcoming_free_agents"])}>
						Upcoming Free Agents
					</a>
				</p>
			)}

			<div className="d-flex gap-5">
				<div>
					{college ? (
						<p>
							You can pay your returning players before the transfer portal
							opens. If you do not sign them before then, they will enter the
							portal and be free to sign with any school.
						</p>
					) : salaryCapType === "soft" ? (
						<p>
							You are allowed to go over the salary cap to re-sign your players
							before they become free agents. If you do not re-sign them before
							free agency begins, they will be free to sign with any team, and
							you won't be able to go over the salary cap to sign them.
						</p>
					) : null}

					<RosterSalarySummary
						capSpace={capSpace}
						college={
							college
								? {
										adMove: college.school!.adMove,
										nilBudget: college.school!.nilBudget,
									}
								: undefined
						}
						numRosterSpots={numRosterSpots}
						payroll={payroll}
					/>

					{college ? null : <SalaryCapInfo className="mb-3" />}

					<p>
						Your unsigned players are asking for a total of{" "}
						<b>{helpers.formatCurrency(sumContracts, "M")}</b>.
						{hasRookies ? (
							<>
								{" "}
								Rookies you just drafted are{" "}
								<span className="text-info">highlighted in blue</span>.
							</>
						) : null}
						{hasDeclared ? (
							<>
								{" "}
								Players going pro are{" "}
								<span className="text-info">highlighted in blue</span>. If you
								don't sign them, they enter the draft.
							</>
						) : null}
					</p>

					{players.length > 0 ? (
						<div className="d-flex gap-2 mb-3">
							<button
								className="btn btn-secondary"
								disabled={
									signablePlayers.length === 0 || (!college && overCapAll)
								}
								onClick={async () => {
									await signAll(
										signablePlayers,
										`${rookiesNeedSigning ? "Signed" : "Re-signed"} ${signablePlayers.length} ${helpers.plural(
											"player",
											signablePlayers.length,
										)}`,
									);
								}}
							>
								{rookiesNeedSigning ? "Sign all" : "Re-sign all"}
							</button>
							{rookiesNeedSigning ? (
								<button
									className="btn btn-secondary"
									disabled={signableRookies.length === 0 || overCapRookies}
									onClick={async () => {
										await signAll(
											signableRookies,
											`Signed ${signableRookies.length} ${helpers.plural(
												"rookie",
												signableRookies.length,
											)}`,
										);
									}}
								>
									Sign all rookies
								</button>
							) : null}
						</div>
					) : null}

					{overCapText ? <p className="text-danger">{overCapText}</p> : null}
				</div>
				<RosterComposition players={userPlayers} />
			</div>

			<DataTable
				cols={cols}
				defaultSort={[
					college ? cols.findIndex((col) => col.key === "stat:per") : 10,
					"desc",
				]}
				name={college ? "StayOrLeave" : "NegotiationList"}
				rows={rows}
			/>

			<NegotiationModal
				{...negotiationModal.props}
				{...(college
					? {
							close: () => setCollegePid(undefined),
							college: collegeRow
								? collegeDeal(collegeRow, college, season)
								: undefined,
							show: collegeRow !== undefined,
						}
					: {})}
			/>
		</>
	);
};

export default NegotiationList;
