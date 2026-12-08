import { useState } from "react";
import clsx from "clsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { Modal } from "../components/Modal.tsx";
import { Mood, wrappedMood } from "../components/Mood.tsx";
import { PlayerPicture } from "../components/PlayerPicture.tsx";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { AdMove, fmtNil } from "../components/CollegeNil.tsx";
import { getCols } from "../../common/getCols.ts";
import { draftPct } from "../../common/college.ts";
import type { View } from "../../common/types.ts";
import type { CollegeStayAction } from "../../worker/core/collegeLevel/stay.ts";

// Stay or Leave on a pro league's college level (worker/core/collegeLevel/
// stay.ts): BBGM's Re-sign Players page (NegotiationList.tsx), same layout
// and columns, for the school you coach's returning players. Each asks for a
// one-year NIL deal; his mood is why he might leave and his odds of coming
// back at his ask. Negotiate, sign him at his ask, or release him; anyone
// not signed when the transfer portal opens walks into it.

type Props = Extract<View<"retention">, { collegeLevel: true }>;
type Row = Props["players"][number];
type SchoolInfo = NonNullable<Props["school"]>;

const act = async (action: CollegeStayAction) => {
	const result = await toWorker("main", "collegeStayAction", action);
	if (result.error) {
		showNotification({ type: "error", text: result.error });
	}
	return result;
};

const widthStyle = { maxWidth: 575 };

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

const STOCK_ORDER = Object.keys(STOCK_SHORT);

type DraftInfo = NonNullable<Row["draft"]>;

const planText = (draft: DraftInfo) =>
	draft.plan === "testing" ? "Testing the waters" : "Declared";

// His stock moved a step at the combine: +1 up, -1 down.
const combineMove = (draft: DraftInfo) => {
	if (!draft.combine || draft.combine.stockBefore === draft.stock) {
		return 0;
	}
	return STOCK_ORDER.indexOf(draft.stock) <
		STOCK_ORDER.indexOf(draft.combine.stockBefore)
		? 1
		: -1;
};

// Where he stands, and how the combine moved him.
const stockLine = (draft: DraftInfo) => {
	const where =
		draft.stock === "undrafted"
			? "undrafted"
			: `${draft.stock} (pick ${draft.pick})`;
	if (!draft.combine) {
		return `${planText(draft)}, projected ${draft.stock === "undrafted" ? "to go undrafted" : where}`;
	}
	const moved = combineMove(draft);
	return `${planText(draft)}. Combine: ${where}${
		moved === 0
			? ""
			: `, ${moved > 0 ? "up" : "down"} from ${draft.combine.stockBefore}`
	}`;
};

// BBGM's negotiation modal (NegotiationModal.tsx): one-year deals only, each
// with his odds of coming back at it.
const NegotiationModal = ({
	row,
	school,
	season,
	room,
	onHide,
}: {
	row: Row;
	school: SchoolInfo;
	season: number;
	room: number;
	onHide: () => void;
}) => (
	<Modal show onHide={onHide}>
		<Modal.Body>
			<button
				type="button"
				className="btn-close"
				aria-label="Close"
				onClick={onHide}
				style={{ position: "absolute", top: 16, right: 16 }}
			/>
			<div className="d-flex gap-2 mb-3" style={widthStyle}>
				<div
					style={{ height: 90, width: 60, marginTop: row.imgURL ? 0 : -10 }}
					className="flex-shrink-0 d-flex justify-content-center align-items-center"
				>
					<PlayerPicture
						face={row.face}
						imgURL={row.imgURL}
						colors={school.colors}
						lazy
					/>
				</div>
				<div className="d-flex flex-column justify-content-end">
					<div className="d-flex flex-wrap gap-2">
						<h1 className="mb-0 text-nowrap">
							<a href={helpers.leagueUrl(["player", row.pid])}>{row.name}</a>
						</h1>
						<div className="d-flex align-items-center">
							<Mood
								defaultType="user"
								p={row}
								school={{ abbrev: school.abbrev }}
							/>
						</div>
					</div>
					<div>
						{row.age} years old; Overall: {row.ratings.ovr}; Potential:{" "}
						{row.ratings.pot}
					</div>
					{row.draft ? (
						<div>
							{stockLine(row.draft)}
							<HelpPopover className="ms-1">
								<b>
									He answers at the withdrawal deadline, when the pro playoffs
									end.
								</b>{" "}
								If he withdraws without an offer from you, he'll enter the
								transfer portal.
							</HelpPopover>
						</div>
					) : (
						<div>
							Re-signing
							<HelpPopover className="ms-1">
								<b>
									If you don't come to an agreement here, {row.name} will enter
									the transfer portal.
								</b>{" "}
								He'll then be free to sign with any school.
							</HelpPopover>
						</div>
					)}
				</div>
				<div className="ms-auto d-none d-sm-flex flex-column justify-content-end align-items-end text-nowrap">
					<div>NIL Budget: {fmtNil(school.nilBudget)}</div>
					<div>Committed: {fmtNil(school.nilCommitted)}</div>
					<div>NIL Left: {fmtNil(room)}</div>
				</div>
			</div>
			<div className="list-group" style={widthStyle}>
				{row.willingAt.map(({ nil, pct }) => {
					// (An offer he's still mulling is NIL you get back.)
					const pending = row.status === "offered" ? (row.offer ?? 0) : 0;
					const offered = row.status === "offered" && nil === row.offer;
					const disabled =
						offered ||
						nil > room + pending ||
						(row.status === "no" && nil <= (row.offer ?? 0));
					return (
						<div
							key={nil}
							className={clsx("d-flex align-items-center list-group-item", {
								"list-group-item-success":
									offered || (nil === row.ask && row.status !== "offered"),
							})}
						>
							<div className="flex-grow-1">
								<b>{fmtNil(nil)}</b>/year for 1 year (through {season + 1}),{" "}
								{pct}% odds he comes back
							</div>
							<button
								type="button"
								className={`btn ${disabled ? "btn-secondary" : "btn-success"}`}
								disabled={disabled}
								title={nil > room + pending ? "Not enough NIL left" : undefined}
								onClick={async () => {
									const result = await act({
										type: "pay",
										pid: row.pid,
										nil,
									});
									if (!result.error) {
										onHide();
									}
								}}
							>
								{offered ? "Offered" : row.draft ? "Offer" : "Sign"}
							</button>
						</div>
					);
				})}
			</div>
		</Modal.Body>
	</Modal>
);

const StayOrLeave = (props: Props) => {
	const [negotiatePid, setNegotiatePid] = useState<number | undefined>();
	const { school, players, open, portalOpen, season } = props;

	if (!school) {
		return (
			<p>
				Pick the school you coach on the{" "}
				<a href={helpers.leagueUrl(["recruiting"])}>Recruiting</a> page.
			</p>
		);
	}
	if (!open) {
		return portalOpen ? (
			<p>
				The <a href={helpers.leagueUrl(["recruiting"])}>transfer portal</a> is
				open.
			</p>
		) : (
			<p>Opens after the national championship game.</p>
		);
	}

	const room = school.nilBudget - school.nilCommitted;
	const negotiateRow = players.find((row) => row.pid === negotiatePid);
	// (Re-sign all leaves those declared for the draft alone.)
	const unsigned = players.filter(
		(row) => row.status === undefined && !row.draft,
	);
	const sumAsks = unsigned.reduce((sum, row) => sum + row.ask, 0);
	const hasDeclared = players.some((row) => row.declared);

	// Phones put what you act on next to the name: his mood, his draft
	// plans, your buttons and his ask.
	const front = [
		"Mood",
		...(hasDeclared ? ["Draft"] : []),
		"Actions",
		"Asking For",
	];
	const colNames = [
		"Name",
		...(window.mobile ? front : []),
		"Pos",
		"Age",
		"Ovr",
		"Pot",
		"stat:yearsWithTeam",
		"stat:min",
		"stat:pts",
		"stat:trb",
		"stat:ast",
		"stat:per",
		"Acquired",
		...(window.mobile ? [] : ["Mood", ...(hasDeclared ? ["Draft"] : [])]),
		"Old Salary",
		...(window.mobile ? [] : ["Asking For"]),
		"Exp",
		...(window.mobile ? [] : ["Actions"]),
	];
	const cols = getCols(colNames, {
		"Old Salary": { title: "Old NIL", desc: "NIL this season" },
		"Asking For": { desc: "NIL for next season" },
		Draft: {
			desc: "Declared for the draft or testing the waters, and his projected stock (teams' word after the combine)",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		Exp: { title: "Yr", desc: "Class next season", sortType: undefined },
		Actions: { width: "1px" },
	});

	const rows: DataTableRow<"player">[] = players.map((p) => {
		let actions;
		if (p.status === "yes") {
			actions = (
				<span className="text-success fw-bold text-nowrap">
					Signed ({fmtNil(p.offer ?? p.ask)})
				</span>
			);
		} else {
			actions = (
				<>
					{p.status === "no" ? "Refuses!" : null}
					{p.status === "walk" ? (
						<span className="text-body-secondary">Released</span>
					) : null}
					{p.status === "offered" ? (
						<span
							className="text-body-secondary text-nowrap"
							title="He answers at the withdrawal deadline"
						>
							Offered {fmtNil(p.offer ?? p.ask)}
						</span>
					) : null}
					<button
						type="button"
						className="btn btn-light-bordered btn-xs"
						onClick={() => setNegotiatePid(p.pid)}
					>
						Negotiate
					</button>
					{p.status === undefined && p.draft ? (
						<button
							type="button"
							className="btn btn-light-bordered btn-xs"
							disabled={p.ask > room}
							title="Offer his ask; he answers at the withdrawal deadline"
							onClick={() => void act({ type: "pay", pid: p.pid, nil: p.ask })}
						>
							Offer
						</button>
					) : null}
					{p.status === undefined && !p.draft ? (
						<>
							<button
								type="button"
								className="btn btn-light-bordered btn-xs"
								disabled={p.ask > room}
								onClick={() =>
									void act({ type: "pay", pid: p.pid, nil: p.ask })
								}
							>
								Sign
							</button>
							<button
								type="button"
								className="btn btn-light-bordered btn-xs"
								onClick={() => void act({ type: "walk", pid: p.pid })}
							>
								Release
							</button>
						</>
					) : null}
				</>
			);
		}

		const cells: Record<string, DataTableRow<"player">["data"][number]> = {
			Name: wrappedPlayerNameLabels({
				pid: p.pid,
				injury: p.injury,
				skills: p.ratings.skills,
				defaultWatch: p.watch,
				firstName: p.firstName,
				lastName: p.lastName,
			}),
			Pos: p.ratings.pos,
			Age: p.age,
			Ovr: p.ratings.ovr,
			Pot: p.ratings.pot,
			"stat:yearsWithTeam": p.stats.yearsWithTeam,
			"stat:min": helpers.roundStat(p.stats.min, "min"),
			"stat:pts": helpers.roundStat(p.stats.pts, "pts"),
			"stat:trb": helpers.roundStat(p.stats.trb, "trb"),
			"stat:ast": helpers.roundStat(p.stats.ast, "ast"),
			"stat:per": helpers.roundStat(p.stats.per, "per"),
			Acquired: {
				value: p.acquired,
				sortValue: p.acquiredSeason,
			},
			Mood: {
				searchValue: wrappedMood({ defaultType: "user", p })?.searchValue,
				sortValue: wrappedMood({ defaultType: "user", p })?.sortValue,
				value: (
					<Mood
						defaultType="user"
						maxWidth
						p={p}
						school={{ abbrev: school.abbrev }}
					/>
				),
			},
			Draft: p.draft
				? {
						value: (
							<a
								className="text-nowrap"
								href={helpers.leagueUrl(["draft_scouting", season])}
								title={`${stockLine(p.draft)}. ${draftPct(p.draft.chance)}% to stay in the draft.`}
							>
								{p.draft.plan === "testing" ? "Testing" : "Declared"}{" "}
								<span
									className={clsx({
										"text-body-secondary": combineMove(p.draft) === 0,
										"text-success": combineMove(p.draft) > 0,
										"text-danger": combineMove(p.draft) < 0,
									})}
								>
									{STOCK_SHORT[p.draft.stock] ?? p.draft.stock}
								</span>
							</a>
						),
						sortValue: p.draft.pick,
						searchValue: `${planText(p.draft)} ${p.draft.stock}`,
					}
				: null,
			"Old Salary":
				p.nil === undefined
					? { value: null, classNames: "text-body-secondary" }
					: {
							value: fmtNil(p.nil),
							sortValue: p.nil,
							classNames: "text-body-secondary",
						},
			"Asking For": { value: fmtNil(p.ask), sortValue: p.ask },
			Exp: p.year,
			Actions: {
				value: actions,
				classNames: "d-flex align-items-center gap-2",
				searchValue: p.status ?? "Negotiate Sign Release",
				sortValue: p.status ?? "Negotiate Sign Release",
			},
		};

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			data: colNames.map((name) => cells[name]!),
			classNames: {
				"table-info":
					p.declared && (p.status === undefined || p.status === "offered"),
				"table-success": p.status === "yes",
			},
		};
	});

	return (
		<>
			{negotiateRow ? (
				<NegotiationModal
					key={negotiateRow.pid}
					row={negotiateRow}
					school={school}
					season={season}
					room={room}
					onHide={() => setNegotiatePid(undefined)}
				/>
			) : null}

			<p>
				You can pay your returning players before the transfer portal opens. If
				you do not sign them before then, they will enter the portal and be free
				to sign with any school.
			</p>

			<div className="mb-3">
				You currently have <b>{school.openSpots}</b> open roster spots and{" "}
				<b className={room > 0 ? "text-success" : undefined}>{fmtNil(room)}</b>{" "}
				of NIL left. <AdMove pct={school.adMove} />{" "}
				<HelpPopover title="NIL Budget">
					Your athletic director's yearly NIL budget for returning players,
					recruits and transfers: {fmtNil(school.nilBudget)}.
				</HelpPopover>
			</div>

			<p>
				Your unsigned players are asking for a total of <b>{fmtNil(sumAsks)}</b>
				.
				{hasDeclared ? (
					<>
						{" "}
						Players who declared for the draft are{" "}
						<span className="text-info">highlighted in blue</span>. They answer
						your offers at the withdrawal deadline, when the pro playoffs end.
					</>
				) : null}
			</p>

			{players.length > 0 ? (
				<div className="d-flex gap-2 mb-3">
					<button
						className="btn btn-secondary"
						disabled={unsigned.length === 0}
						onClick={async () => {
							const result = await act({ type: "payAll" });
							if (!result.error) {
								showNotification({
									type: "success",
									text: `Re-signed ${result.agreed ?? 0} ${helpers.plural("player", result.agreed ?? 0)}${result.refused ? `, ${result.refused} refused` : ""}.`,
								});
							}
						}}
					>
						Re-sign all
					</button>
				</div>
			) : null}

			{sumAsks > room ? (
				<p className="text-danger">
					You don't have enough NIL to sign all your players.
				</p>
			) : null}

			<DataTable
				cols={cols}
				defaultSort={[colNames.indexOf("stat:per"), "desc"]}
				defaultStickyCols={window.mobile ? 0 : 1}
				name="StayOrLeave"
				rows={rows}
			/>
		</>
	);
};

export default StayOrLeave;
