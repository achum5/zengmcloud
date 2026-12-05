import { useState } from "react";
import clsx from "clsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { Col, DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { Modal } from "../components/Modal.tsx";
import { fmtNil } from "../components/CollegeNil.tsx";
import type { View } from "../../common/types.ts";
import type { CollegeStayAction } from "../../worker/core/collegeLevel/stay.ts";

// Stay or Leave on a pro league's college level (worker/core/collegeLevel/
// stay.ts): BBGM's re-sign screen for your returning players. Each asks for
// a one-year NIL deal and shows how likely he is to come back at it. Pay
// him, let him go, or he refuses; anyone not paid when the portal opens
// walks into it.

type Props = Extract<View<"retention">, { collegeLevel: true }>;
type Row = Props["players"][number];

const act = async (action: CollegeStayAction) => {
	const result = await toWorker("main", "collegeStayAction", action);
	if (result.error) {
		showNotification({ type: "error", text: result.error });
	}
	return result;
};

const willingClass = (pct: number) =>
	pct >= 70 ? "text-success" : pct >= 40 ? "text-warning" : "text-danger";

const PayModal = ({
	row,
	room,
	onHide,
}: {
	row: Row;
	room: number;
	onHide: () => void;
}) => (
	<Modal show onHide={onHide}>
		<Modal.Header closeButton>
			{row.firstName} {row.lastName}
		</Modal.Header>
		<Modal.Body>
			<div className="d-grid gap-2">
				{row.willingAt.map(({ nil, pct }) => (
					<button
						key={nil}
						type="button"
						className="btn btn-light-bordered d-flex justify-content-between"
						disabled={
							nil > room || (row.status === "no" && nil <= (row.offer ?? 0))
						}
						onClick={async () => {
							const result = await act({ type: "pay", pid: row.pid, nil });
							if (!result.error) {
								onHide();
							}
						}}
					>
						<span>{fmtNil(nil)}/yr</span>
						<span className={willingClass(pct)}>{pct}% willing</span>
					</button>
				))}
			</div>
			<div className="text-body-secondary small mt-2">
				{fmtNil(room)} NIL left
			</div>
		</Modal.Body>
	</Modal>
);

const statusCell = (row: Row) => {
	if (row.status === "yes") {
		return (
			<span className="text-success fw-bold text-nowrap">
				Back ({fmtNil(row.offer ?? row.ask)})
			</span>
		);
	}
	if (row.status === "no") {
		return <span className="text-danger fw-bold">Refused</span>;
	}
	if (row.status === "walk") {
		return <span className="text-body-secondary">Leaving</span>;
	}
	return null;
};

const StayOrLeave = (props: Props) => {
	const [payPid, setPayPid] = useState<number | undefined>();
	const { school, players, open, portalOpen } = props;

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
	const payRow = players.find((row) => row.pid === payPid);
	const undecided = players.filter((row) => row.status === undefined);

	const cols: Col[] = [
		{ title: "Name", sortType: "name" },
		{ title: "Pos" },
		{ title: "Yr", desc: "Class next season" },
		{ title: "Ovr", sortSequence: ["desc", "asc"], sortType: "number" },
		{ title: "Pot", sortSequence: ["desc", "asc"], sortType: "number" },
		{
			title: "Willing",
			desc: "Chance he comes back if you pay his ask",
			sortSequence: ["desc", "asc"],
			sortType: "number",
		},
		{
			title: "Asking For",
			desc: "NIL a year for next season",
			sortSequence: ["desc", "asc"],
			sortType: "number",
		},
		{ title: "", noSearch: true, sortSequence: [] },
		{ title: "MIN", sortSequence: ["desc", "asc"], sortType: "number" },
		{ title: "PTS", sortSequence: ["desc", "asc"], sortType: "number" },
		{ title: "TRB", sortSequence: ["desc", "asc"], sortType: "number" },
		{ title: "AST", sortSequence: ["desc", "asc"], sortType: "number" },
		{
			title: "NIL",
			desc: "NIL this season",
			sortSequence: ["desc", "asc"],
			sortType: "number",
		},
		{ title: "Why", noSearch: true },
	];

	// What a coach decides with first, for phones: the player, how good he
	// is, whether he'd come back and for how much, and the buttons.
	const ORDER = [0, 3, 5, 6, 7, 1, 2, 4, 8, 9, 10, 11, 12, 13];
	const rows: DataTableRow<"player">[] = players.map((row) => ({
		key: row.pid,
		metadata: {
			type: "player",
			pid: row.pid,
			season: props.season,
			playoffs: "regularSeason",
		},
		classNames: {
			"table-success": row.status === "yes",
			"table-danger": row.status === "no",
		},
		data: ((cells) => ORDER.map((i) => cells[i]))([
			wrappedPlayerNameLabels({
				pid: row.pid,
				injury: row.injury,
				skills: row.skills,
				firstName: row.firstName,
				lastName: row.lastName,
			}),
			row.pos,
			row.year,
			row.ovr,
			row.pot,
			{
				value: (
					<span className={clsx("fw-bold", willingClass(row.willing))}>
						{row.willing}%
					</span>
				),
				sortValue: row.willing,
			},
			{ value: fmtNil(row.ask), sortValue: row.ask },
			{
				value:
					row.status === "yes" ? (
						statusCell(row)
					) : (
						<div className="d-flex align-items-center gap-2 text-nowrap">
							{statusCell(row)}
							<button
								type="button"
								className="btn btn-xs btn-primary"
								onClick={() => setPayPid(row.pid)}
							>
								Pay
							</button>
							{row.status === undefined ? (
								<button
									type="button"
									className="btn btn-xs btn-light-bordered"
									onClick={() => void act({ type: "walk", pid: row.pid })}
								>
									Let go
								</button>
							) : null}
						</div>
					),
				searchValue: row.status ?? "",
			},
			helpers.roundStat(row.min, "min"),
			helpers.roundStat(row.pts, "pts"),
			helpers.roundStat(row.trb, "trb"),
			helpers.roundStat(row.ast, "ast"),
			{
				value: row.nil !== undefined ? fmtNil(row.nil) : "",
				sortValue: row.nil ?? 0,
			},
			{
				value: <span className="text-nowrap">{row.reasons.join(", ")}</span>,
				sortValue: row.reasons.join(","),
			},
		]),
	}));

	return (
		<>
			{payRow ? (
				<PayModal
					key={payRow.pid}
					row={payRow}
					room={room}
					onHide={() => setPayPid(undefined)}
				/>
			) : null}
			<p className="mb-3 d-flex flex-wrap align-items-center column-gap-3 row-gap-2">
				<a
					href={helpers.leagueUrl(["roster", `${school.abbrev}_${school.tid}`])}
				>
					{school.region} {school.name}
				</a>
				<span className="text-nowrap">
					NIL next season: {fmtNil(school.nilCommitted)} of{" "}
					{fmtNil(school.nilBudget)}
				</span>
				<button
					type="button"
					className="btn btn-sm btn-primary"
					disabled={undecided.length === 0}
					title="Pay every undecided player his ask"
					onClick={async () => {
						const result = await act({ type: "payAll" });
						if (!result.error) {
							showNotification({
								type: "success",
								text: `${result.agreed ?? 0} coming back, ${result.refused ?? 0} refused.`,
							});
						}
					}}
				>
					Pay all
				</button>
			</p>
			{players.length > 0 ? (
				<DataTable
					cols={ORDER.map((i) => cols[i]!)}
					defaultSort={[1, "desc"]}
					defaultStickyCols={1}
					name="StayOrLeave"
					rows={rows}
				/>
			) : (
				<p>Nobody's coming back.</p>
			)}
		</>
	);
};

export default StayOrLeave;
