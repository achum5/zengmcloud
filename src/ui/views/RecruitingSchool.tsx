import { useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { Col, DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { CountryFlag } from "../components/CountryFlag.tsx";
import { Modal } from "../components/Modal.tsx";
import { Height } from "../components/Height.tsx";
import { AdMove, fmtNil, fmtRange, Stars } from "../components/CollegeNil.tsx";
import type {
	RecruitPriority,
	RecruitPromise,
} from "../../common/collegeTypes.ts";
import type { View } from "../../common/types.ts";
import type { SchoolRecruitAction } from "../../worker/core/collegeLevel/recruiting.ts";

// Recruiting on a pro league's college level (worker/core/collegeLevel/
// recruiting.ts): a short target list, each kid High, Medium or Low, your
// offers and official visits, and the week's news.

type Props = Extract<View<"recruiting">, { collegeLevel: true }>;
type Recruit = Props["recruits"][number];

const act = async (action: SchoolRecruitAction) => {
	const result = await toWorker("main", "collegeSchoolRecruitAction", action);
	if (result.error) {
		showNotification({ type: "error", text: result.error });
	}
	return !result.error;
};

const PRIORITY_LABELS: Record<RecruitPriority, string> = {
	3: "High",
	2: "Medium",
	1: "Low",
};

const PROMISE_LABELS: Record<RecruitPromise, string> = {
	starter: "Start as a freshman",
	minutes: "20+ minutes",
};

const ordinal = (n: number) =>
	`${n}${n === 1 ? "st" : n === 2 ? "nd" : n === 3 ? "rd" : "th"}`;

const OfferModal = ({
	recruit,
	nilLeft,
	portal,
	onHide,
}: {
	recruit: Recruit;
	nilLeft: number;
	portal: boolean;
	onHide: () => void;
}) => {
	const [amount, setAmount] = useState(
		String(
			recruit.offer ??
				Math.min(
					Math.round((recruit.askRange[0] + recruit.askRange[1]) / 2),
					nilLeft,
				),
		),
	);
	const [promise, setPromise] = useState<RecruitPromise | "">(
		recruit.promise ?? "",
	);
	const value = Number(amount);
	const valid = Number.isFinite(value) && value >= 0;
	const room = nilLeft + (recruit.offer ?? 0);

	return (
		<Modal show onHide={onHide}>
			<Modal.Header closeButton>
				{recruit.firstName} {recruit.lastName} <Stars stars={recruit.stars} />
			</Modal.Header>
			<Modal.Body>
				<p className="mb-2">
					Wants {recruit.wants.join(", ").toLowerCase()}. Looking for{" "}
					<b>{fmtNil(recruit.askRange[0])}</b>–
					<b>{fmtNil(recruit.askRange[1])}</b>/yr in NIL.
				</p>
				<label className="form-label" htmlFor="recruit-nil">
					NIL ({fmtNil(room)} left{portal ? "" : " for this class"})
				</label>
				<div className="input-group mb-3">
					<span className="input-group-text">$</span>
					<input
						id="recruit-nil"
						type="number"
						className="form-control"
						min={0}
						step={5}
						value={amount}
						onChange={(event) => setAmount(event.target.value)}
					/>
					<span className="input-group-text">k/yr</span>
				</div>
				<label className="form-label" htmlFor="recruit-promise">
					Promise
				</label>
				<select
					id="recruit-promise"
					className="form-select"
					value={promise}
					onChange={(event) =>
						setPromise(event.target.value as RecruitPromise | "")
					}
				>
					<option value="">None</option>
					{(Object.keys(PROMISE_LABELS) as RecruitPromise[]).map((key) => (
						<option key={key} value={key}>
							{portal && key === "starter" ? "Starter" : PROMISE_LABELS[key]}
						</option>
					))}
				</select>
			</Modal.Body>
			<Modal.Footer>
				{recruit.offer !== undefined ? (
					<button
						type="button"
						className="btn btn-danger me-auto"
						onClick={async () => {
							if (await act({ type: "pull", pid: recruit.pid })) {
								onHide();
							}
						}}
					>
						Pull offer
					</button>
				) : null}
				<button type="button" className="btn btn-secondary" onClick={onHide}>
					Cancel
				</button>
				<button
					type="button"
					className="btn btn-primary"
					disabled={!valid}
					onClick={async () => {
						if (
							await act({
								type: "offer",
								pid: recruit.pid,
								nil: value,
								promise: promise === "" ? undefined : promise,
							})
						) {
							onHide();
						}
					}}
				>
					{recruit.offer !== undefined ? "Update offer" : "Offer scholarship"}
				</button>
			</Modal.Footer>
		</Modal>
	);
};

const PickSchool = ({
	schoolsList,
	userSid,
}: Pick<Props, "schoolsList" | "userSid">) => {
	const [sid, setSid] = useState(
		String(userSid ?? schoolsList.find((s) => !s.taken)?.sid ?? 0),
	);
	return (
		<div className="d-flex flex-wrap gap-2 align-items-center">
			<select
				className="form-select w-auto"
				value={sid}
				onChange={(event) => setSid(event.target.value)}
			>
				{schoolsList.map((s) => (
					<option key={s.sid} value={s.sid} disabled={s.taken}>
						{s.name}
					</option>
				))}
			</select>
			<button
				type="button"
				className="btn btn-primary"
				disabled={Number(sid) === userSid}
				onClick={() => void act({ type: "coach", sid: Number(sid) })}
			>
				Coach this school
			</button>
		</div>
	);
};

const nameCell = (r: Recruit) =>
	wrappedPlayerNameLabels({
		pid: r.pid,
		firstName: r.firstName,
		lastName: r.lastName,
		skills: r.skills,
	});

const statusCell = (r: Recruit) =>
	r.committed
		? {
				value: (
					<a
						className={r.committedToYou ? "text-success fw-bold" : undefined}
						href={helpers.leagueUrl([
							"roster",
							`${r.committed.abbrev}_${r.committed.tid}`,
						])}
					>
						{r.committed.abbrev}
					</a>
				),
				sortValue: r.committed.abbrev,
				searchValue: r.committed.abbrev,
			}
		: { value: "Open", sortValue: "~" };

// The columns both tables start with. A transfer shows the school he's
// leaving and his scoring where a recruit shows his hometown and height.
const baseCols = (portal: boolean): Col[] => [
	{
		title: "#",
		desc: portal ? "Portal Rank" : "Class Rank",
		sortType: "number",
	},
	{ title: "Name", sortType: "name" },
	{ title: "Pos" },
	{ title: "Stars", sortSequence: ["desc", "asc"], sortType: "number" },
	{
		title: "Ovr",
		desc: "Overall rating, as well as you've scouted him",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	{
		title: "Pot",
		desc: "Potential rating, as well as you've scouted him",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	portal
		? {
				title: "PTS",
				desc: "Points per game last season",
				sortSequence: ["desc", "asc"],
				sortType: "number",
			}
		: { title: "Hgt", sortType: "number" },
	portal
		? { title: "From", desc: "School he's leaving, class next season" }
		: { title: "Home", desc: "Hometown" },
	{ title: "Wants", noSearch: true },
];

const baseData = (r: Recruit) => [
	r.rank,
	nameCell(r),
	r.pos,
	{
		value: <Stars stars={r.stars} />,
		sortValue: r.stars,
		searchValue: r.stars,
	},
	{
		value: <span title={`${r.scouted}% scouted`}>{fmtRange(r.ovr)}</span>,
		sortValue: (r.ovr[0] + r.ovr[1]) / 2,
	},
	{
		value: <span title={`${r.scouted}% scouted`}>{fmtRange(r.pot)}</span>,
		sortValue: (r.pot[0] + r.pot[1]) / 2,
	},
	r.transfer
		? {
				value: helpers.roundStat(r.transfer.ppg, "pts"),
				sortValue: r.transfer.ppg,
			}
		: { value: <Height inches={r.hgt} />, sortValue: r.hgt },
	r.transfer
		? {
				value: (
					<span className="text-nowrap">
						<a
							href={helpers.leagueUrl([
								"roster",
								`${r.transfer.abbrev}_${r.transfer.tid}`,
							])}
						>
							{r.transfer.abbrev}
						</a>{" "}
						<span className="text-body-secondary">{r.transfer.year}</span>
					</span>
				),
				sortValue: r.transfer.abbrev,
				searchValue: r.transfer.abbrev,
			}
		: {
				value: (
					<span className="d-flex align-items-center gap-1 text-nowrap">
						<CountryFlag country={r.bornLoc} />
						{r.state ?? ""}
					</span>
				),
				sortValue: r.state ?? r.bornLoc,
				searchValue: r.bornLoc,
			},
	{
		value: <span className="text-nowrap">{r.wants.join(", ")}</span>,
		sortValue: r.wants.join(","),
	},
];

const RecruitingSchool = (props: Props) => {
	const [offerPid, setOfferPid] = useState<number | undefined>();
	const { school, recruits, week, lastWeek, portal } = props;

	if (!school) {
		return (
			<>
				<p>Pick the school you coach.</p>
				<PickSchool schoolsList={props.schoolsList} userSid={props.userSid} />
			</>
		);
	}

	const over = week === undefined;
	const nilLeft = school.nilBudget - school.nilPledged;
	const targets = recruits.filter((r) => r.priority !== undefined);
	const offerRecruit = recruits.find((r) => r.pid === offerPid);
	const commits = recruits.filter((r) => r.committedToYou);

	// What a coach works with first, for phones: standing and moves before
	// the rest of the scouting report.
	const ORDER = [0, 1, 3, 2, 4, 5, 10, 9, 13, 14, 12, 11, 6, 7, 8, 15];
	const targetColsAll: Col[] = [
		...baseCols(!!portal),
		{ title: "Priority" },
		{
			title: "You",
			desc: "Where your school stands with him",
			sortType: "number",
		},
		{ title: "Leaders", desc: "Schools leading for him", noSearch: true },
		{ title: "Status" },
		{ title: "Offer", desc: "Your scholarship offer (NIL)" },
		{ title: "Visit", desc: "Official visit" },
		{ title: "", noSearch: true, sortSequence: [] },
	];
	const targetCols = ORDER.map((i) => targetColsAll[i]!);
	const targetCells = (r: Recruit) => [
		...baseData(r),
		{
			value: (
				<select
					className="form-select form-select-sm"
					style={{ width: 90 }}
					value={r.priority}
					disabled={over}
					onChange={(event) =>
						void act({
							type: "priority",
							pid: r.pid,
							priority: Number(event.target.value) as RecruitPriority,
						})
					}
				>
					{([3, 2, 1] as const).map((x) => (
						<option key={x} value={x}>
							{PRIORITY_LABELS[x]}
						</option>
					))}
				</select>
			),
			sortValue: r.priority ?? 0,
		},
		{
			value: r.place !== undefined ? `${ordinal(r.place)} of ${r.suitors}` : "",
			sortValue: r.place ?? 99,
		},
		{
			value: (
				<span className="text-nowrap">
					{r.leaders.map((x, i) => (
						<span
							key={x.tid}
							className={x.tid === school.tid ? "fw-bold" : undefined}
						>
							{i > 0 ? ", " : ""}
							{x.abbrev}
						</span>
					))}
				</span>
			),
			sortValue: r.leaders[0]?.abbrev ?? "",
		},
		statusCell(r),
		{
			value: (
				<button
					type="button"
					className={`btn btn-xs ${r.offer !== undefined ? "btn-success" : "btn-light-bordered"}`}
					disabled={over}
					title={r.promise ? PROMISE_LABELS[r.promise] : undefined}
					onClick={() => setOfferPid(r.pid)}
				>
					{r.offer !== undefined
						? `${fmtNil(r.offer)}${r.promise ? "*" : ""}`
						: "Offer"}
				</button>
			),
			sortValue: r.offer ?? -1,
		},
		{
			value:
				r.visitWeek !== undefined ? (
					<span className="text-nowrap">
						{week !== undefined && r.visitWeek <= week
							? "Done"
							: portal
								? `Rd ${Math.ceil(r.visitWeek / portal.weeksPerRound)}`
								: `Wk ${r.visitWeek}`}
					</span>
				) : (
					<button
						type="button"
						className="btn btn-xs btn-light-bordered"
						disabled={
							over ||
							r.offer === undefined ||
							school.visitsUsed >= school.visitsMax
						}
						title={r.offer === undefined ? "Offer him first" : undefined}
						onClick={() => void act({ type: "visit", pid: r.pid })}
					>
						Invite
					</button>
				),
			sortValue: r.visitWeek ?? 99,
		},
		{
			value: (
				<button
					type="button"
					className="btn btn-xs btn-light-bordered"
					title="Remove from your list"
					onClick={() => void act({ type: "remove", pid: r.pid })}
				>
					Remove
				</button>
			),
		},
	];
	const targetRows: DataTableRow<"player">[] = targets.map((r) => ({
		key: r.pid,
		metadata: {
			type: "player",
			pid: r.pid,
			season: props.season,
			playoffs: "regularSeason",
		},
		classNames: { "table-success": r.committedToYou },
		data: ((cells) => ORDER.map((k) => cells[k]!))(targetCells(r)),
	}));

	const classCols: Col[] = [
		...baseCols(!!portal),
		{ title: "Status" },
		{ title: "", noSearch: true, sortSequence: [] },
	];
	const classRows: DataTableRow<"player">[] = recruits.map((r) => ({
		key: r.pid,
		metadata: {
			type: "player",
			pid: r.pid,
			season: props.season,
			playoffs: "regularSeason",
		},
		classNames: { "table-info": r.priority !== undefined },
		data: [
			...baseData(r),
			statusCell(r),
			{
				value:
					r.priority !== undefined ? (
						<span className="text-body-secondary">On list</span>
					) : (
						<button
							type="button"
							className="btn btn-xs btn-light-bordered"
							disabled={over || targets.length >= props.maxTargets}
							onClick={() => void act({ type: "add", pid: r.pid })}
						>
							Add
						</button>
					),
			},
		],
	}));

	const latest = school.digest.slice(0, 2);

	return (
		<>
			{offerRecruit ? (
				<OfferModal
					key={offerRecruit.pid}
					recruit={offerRecruit}
					nilLeft={nilLeft}
					portal={!!portal}
					onHide={() => setOfferPid(undefined)}
				/>
			) : null}

			<p className="mb-1">
				<a
					href={helpers.leagueUrl(["roster", `${school.abbrev}_${school.tid}`])}
				>
					{school.region} {school.name}
				</a>
				{" · "}
				{portal
					? `Transfer portal, round ${portal.round} of ${portal.rounds}, closes at the preseason`
					: over
						? "Recruiting is over for this class"
						: `Week ${week} of ${lastWeek}, signing day after the season`}
			</p>
			<p className="mb-3 d-flex flex-wrap column-gap-3">
				<span className="text-nowrap">Open scholarships: {school.open}</span>
				<span className="text-nowrap">
					{portal ? "Transfers" : "Commits"}: {commits.length}
				</span>
				<span className="text-nowrap">
					NIL: {fmtNil(nilLeft)} left of {fmtNil(school.nilBudget)}{" "}
					<AdMove pct={school.adMove} />
				</span>
				<span className="text-nowrap">
					Visits: {school.visitsUsed} of {school.visitsMax}
				</span>
			</p>
			<div className="d-flex flex-wrap gap-3 align-items-center mb-3">
				<div className="form-check form-switch mb-0">
					<input
						className="form-check-input"
						type="checkbox"
						id="auto-recruit"
						checked={school.auto}
						onChange={(event) =>
							void act({ type: "auto", auto: event.target.checked })
						}
					/>
					<label
						className="form-check-label"
						htmlFor="auto-recruit"
						title="Recruit like a computer school"
					>
						Auto recruit
					</label>
				</div>
			</div>

			{latest.length > 0 ? (
				<>
					<h2>{portal ? "Latest" : "This week"}</h2>
					{latest.map((d, i) => (
						<div
							key={d.week}
							className={i > 0 ? "text-body-secondary" : undefined}
						>
							{i > 0 ? (
								<div className="small">
									{portal
										? d.week === 0
											? "Opened"
											: d.week > lastWeek
												? "Closed"
												: `Round ${Math.round(d.week / portal.weeksPerRound)}`
										: d.week > lastWeek
											? "Signing day"
											: `Week ${d.week}`}
								</div>
							) : null}
							<ul className="mb-2">
								{d.lines.map((line, j) => (
									<li key={j}>{line}</li>
								))}
							</ul>
						</div>
					))}
				</>
			) : null}

			<h2>
				Your list{" "}
				<span className="text-body-secondary fs-6">
					{targets.length} of {props.maxTargets}
				</span>
			</h2>
			{targets.length > 0 ? (
				<DataTable
					cols={targetCols}
					defaultSort={[0, "asc"]}
					defaultStickyCols={2}
					name="RecruitingTargets"
					rows={targetRows}
				/>
			) : (
				<p>Add players from the {portal ? "portal" : "class"} below.</p>
			)}

			<h2 className="mt-3">
				{portal ? "Transfer portal" : `Class of ${props.season + 1}`}
			</h2>
			<DataTable
				cols={classCols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={2}
				name="RecruitingClass"
				pagination
				rows={classRows}
			/>

			<div className="mt-4">
				<PickSchool schoolsList={props.schoolsList} userSid={props.userSid} />
			</div>
		</>
	);
};

export default RecruitingSchool;
