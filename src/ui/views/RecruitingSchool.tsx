import { useState } from "react";
import clsx from "clsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { Col, DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { CountryFlag } from "../components/CountryFlag.tsx";
import { Modal } from "../components/Modal.tsx";
import { Mood, wrappedMood } from "../components/Mood.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { PlayerPicture } from "../components/PlayerPicture.tsx";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { AdMove, fmtNil, Stars } from "../components/CollegeNil.tsx";
import { getCols } from "../../common/getCols.ts";
import { useLocal } from "../util/local.ts";
import type {
	RecruitPriority,
	RecruitPromise,
} from "../../common/collegeTypes.ts";
import type { View } from "../../common/types.ts";
import type { SchoolRecruitAction } from "../../worker/core/collegeLevel/recruiting.ts";

// Recruiting on a pro league's college level (worker/core/collegeLevel/
// recruiting.ts), laid out like BBGM's Free Agents page (FreeAgents.tsx):
// the high school class, or the transfer portal in the offseason, with each
// player's mood about your school and his NIL ask. Recruit puts him on your
// list (where your weekly effort and scouting go, split by priority);
// Negotiate is BBGM's negotiation window, with NIL offers, a promise and an
// official visit.

type Props = Extract<View<"recruiting">, { collegeLevel: true }>;
type Recruit = Props["recruits"][number];
type SchoolInfo = NonNullable<Props["school"]>;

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

const widthStyle = { maxWidth: 575 };

// BBGM's negotiation window (NegotiationModal.tsx): NIL offers, each with
// his odds of picking you, plus a promise and an official visit.
const NegotiationModal = ({
	recruit,
	school,
	nilLeft,
	portal,
	week,
	onHide,
}: {
	recruit: Recruit;
	school: SchoolInfo;
	nilLeft: number;
	portal: Props["portal"];
	week: number | undefined;
	onHide: () => void;
}) => {
	const [promise, setPromise] = useState<RecruitPromise | "">(
		recruit.promise ?? "",
	);
	const room = nilLeft + (recruit.offer ?? 0);
	const over = week === undefined;

	return (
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
						style={{
							height: 90,
							width: 60,
							marginTop: recruit.imgURL ? 0 : -10,
						}}
						className="flex-shrink-0 d-flex justify-content-center align-items-center"
					>
						<PlayerPicture
							face={recruit.face}
							imgURL={recruit.imgURL}
							colors={school.colors}
							lazy
						/>
					</div>
					<div className="d-flex flex-column justify-content-end">
						<div className="d-flex flex-wrap gap-2">
							<h1 className="mb-0 text-nowrap">
								<a href={helpers.leagueUrl(["player", recruit.pid])}>
									{recruit.name}
								</a>
							</h1>
							<div className="d-flex align-items-center">
								<Mood
									defaultType="user"
									p={recruit}
									school={{ abbrev: school.abbrev }}
								/>
							</div>
						</div>
						<div>
							{recruit.age} years old; Overall: {recruit.ratings.ovr};
							Potential: {recruit.ratings.pot}
						</div>
						<div>
							<Stars stars={recruit.stars} />{" "}
							{recruit.transfer
								? `Transfer from ${recruit.transfer.abbrev}`
								: `#${recruit.rank} in the class`}
							<HelpPopover className="ms-1">
								He picks a school once he's ready and one is clearly ahead.{" "}
								{portal
									? "The portal closes at the preseason."
									: "Signing day is after the season."}
							</HelpPopover>
						</div>
					</div>
					<div className="ms-auto d-none d-sm-flex flex-column justify-content-end align-items-end text-nowrap">
						<div>NIL Budget: {fmtNil(school.nilBudget)}</div>
						<div>Pledged: {fmtNil(school.nilPledged)}</div>
						<div>NIL Left: {fmtNil(nilLeft)}</div>
					</div>
				</div>
				<div className="d-flex flex-wrap gap-2 mb-3" style={widthStyle}>
					<select
						className="form-select w-auto"
						aria-label="Promise"
						value={promise}
						disabled={over}
						onChange={(event) =>
							setPromise(event.target.value as RecruitPromise | "")
						}
					>
						<option value="">No promise</option>
						{(Object.keys(PROMISE_LABELS) as RecruitPromise[]).map((key) => (
							<option key={key} value={key}>
								{portal && key === "starter" ? "Starter" : PROMISE_LABELS[key]}
							</option>
						))}
					</select>
					{recruit.visitWeek !== undefined ? (
						<span className="align-self-center">
							Official visit:{" "}
							{week !== undefined && recruit.visitWeek <= week
								? "done"
								: portal
									? `round ${Math.ceil(recruit.visitWeek / portal.weeksPerRound)}`
									: `week ${recruit.visitWeek}`}
						</span>
					) : (
						<button
							type="button"
							className="btn btn-light-bordered"
							disabled={
								over ||
								recruit.offer === undefined ||
								school.visitsUsed >= school.visitsMax
							}
							title={
								recruit.offer === undefined ? "Offer him first" : undefined
							}
							onClick={() => void act({ type: "visit", pid: recruit.pid })}
						>
							Official visit ({school.visitsMax - school.visitsUsed} left)
						</button>
					)}
				</div>
				<div className="list-group" style={widthStyle}>
					{recruit.offerOdds.map(({ nil, pct }) => {
						const current =
							recruit.offer === nil && (recruit.promise ?? "") === promise;
						const disabled = over || nil > room || current;
						return (
							<div
								key={nil}
								className={clsx("d-flex align-items-center list-group-item", {
									"list-group-item-success": nil === recruit.ask,
								})}
							>
								<div className="flex-grow-1">
									<b>{fmtNil(nil)}</b>/year, {pct}% odds he picks you
								</div>
								<button
									type="button"
									className={`btn ${disabled ? "btn-secondary" : "btn-success"}`}
									disabled={disabled}
									title={nil > room ? "Not enough NIL left" : undefined}
									onClick={() =>
										void act({
											type: "offer",
											pid: recruit.pid,
											nil,
											promise: promise === "" ? undefined : promise,
										})
									}
								>
									{current ? "Offered" : "Offer"}
								</button>
							</div>
						);
					})}
				</div>
				{recruit.offer !== undefined && !over ? (
					<button
						type="button"
						className="btn btn-danger mt-3"
						onClick={async () => {
							if (await act({ type: "pull", pid: recruit.pid })) {
								onHide();
							}
						}}
					>
						Pull offer
					</button>
				) : null}
			</Modal.Body>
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

const RecruitingSchool = (props: Props) => {
	const [negotiatePid, setNegotiatePid] = useState<number | undefined>();
	const [onlyAffordable, setOnlyAffordable] = useState(false);
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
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
	const negotiateRecruit = recruits.find((r) => r.pid === negotiatePid);
	const latest = school.digest[0];

	const cols = getCols(
		[
			"Name",
			"Pos",
			"Age",
			"Ovr",
			"Pot",
			...(portal
				? ["stat:min", "stat:pts", "stat:trb", "stat:ast", "stat:per"]
				: [
						{
							title: "Stars",
							desc: "Recruiting rating (class rank)",
							sortSequence: ["desc", "asc"],
							sortType: "number",
						} satisfies Col,
						{ title: "Home", desc: "Hometown" } satisfies Col,
					]),
			"Mood",
			"Asking For",
			...(portal ? ["Exp"] : []),
			"Actions",
		],
		{
			Ovr: { desc: "Overall rating, as well as you've scouted him" },
			Pot: { desc: "Potential rating, as well as you've scouted him" },
			"Asking For": { desc: "NIL a year" },
			Exp: { title: "Yr", desc: "Class next season", sortType: undefined },
			Actions: { width: "1px" },
		},
	);

	const shown = recruits.filter(
		(r) => !onlyAffordable || r.ask <= nilLeft || r.offer !== undefined,
	);

	const toRow = (r: Recruit): DataTableRow<"player"> => {
		const onList = r.priority !== undefined;
		const actions = (
			<>
				{r.committedToYou ? (
					<span className="text-success fw-bold">Committed</span>
				) : r.committed ? (
					<a
						href={helpers.leagueUrl([
							"roster",
							`${r.committed.abbrev}_${r.committed.tid}`,
						])}
						title="Committed"
					>
						{r.committed.abbrev}
					</a>
				) : null}
				{over ? null : onList ? (
					<>
						<select
							className="form-select form-select-sm"
							style={{ width: 92 }}
							aria-label="Priority"
							title="Priority: how much of your weekly recruiting and scouting goes to him"
							value={r.priority}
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
						<button
							type="button"
							className="btn btn-light-bordered btn-xs"
							disabled={gameSimInProgress}
							onClick={() => setNegotiatePid(r.pid)}
						>
							Negotiate
						</button>
						{r.offer === undefined ? (
							<button
								type="button"
								className="btn btn-light-bordered btn-xs"
								disabled={gameSimInProgress || r.ask > nilLeft}
								title={r.ask > nilLeft ? "Not enough NIL left" : undefined}
								onClick={() =>
									void act({ type: "offer", pid: r.pid, nil: r.ask })
								}
							>
								Offer
							</button>
						) : (
							<span
								className="text-success text-nowrap"
								title={r.promise ? PROMISE_LABELS[r.promise] : undefined}
							>
								Offered {fmtNil(r.offer)}
								{r.promise ? "*" : ""}
							</span>
						)}
						<button
							type="button"
							className="btn btn-light-bordered btn-xs"
							title="Take him off your list"
							onClick={() => void act({ type: "remove", pid: r.pid })}
						>
							✕
						</button>
					</>
				) : (
					<button
						type="button"
						className="btn btn-light-bordered btn-xs"
						disabled={targets.length >= props.maxTargets}
						title={
							targets.length >= props.maxTargets
								? `Your list is full (${props.maxTargets})`
								: "Put him on your list"
						}
						onClick={() => void act({ type: "add", pid: r.pid })}
					>
						Recruit
					</button>
				)}
			</>
		);

		return {
			key: r.pid,
			metadata: {
				type: "player",
				pid: r.pid,
				season: props.season,
				playoffs: "regularSeason",
			},
			classNames: { "table-success": r.committedToYou },
			data: [
				wrappedPlayerNameLabels({
					pid: r.pid,
					injury: r.injury,
					skills: r.ratings.skills,
					defaultWatch: r.watch,
					firstName: r.firstName,
					lastName: r.lastName,
				}),
				r.ratings.pos,
				r.age,
				{
					value: r.ratings.ovr,
					title: `${r.scouted}% scouted`,
				},
				{
					value: r.ratings.pot,
					title: `${r.scouted}% scouted`,
				},
				...(r.stats
					? [
							helpers.roundStat(r.stats.min, "min"),
							helpers.roundStat(r.stats.pts, "pts"),
							helpers.roundStat(r.stats.trb, "trb"),
							helpers.roundStat(r.stats.ast, "ast"),
							helpers.roundStat(r.stats.per, "per"),
						]
					: [
							{
								value: (
									<span title={`#${r.rank} in the class`}>
										<Stars stars={r.stars} />
									</span>
								),
								sortValue: -r.rank,
								searchValue: r.stars,
							},
							{
								value: (
									<span className="d-flex align-items-center gap-1 text-nowrap">
										<CountryFlag country={r.bornLoc} />
										{r.state ?? ""}
									</span>
								),
								sortValue: r.state ?? r.bornLoc,
								searchValue: r.bornLoc,
							},
						]),
				r.mood
					? {
							...wrappedMood({ defaultType: "user", maxWidth: true, p: r }),
							value: (
								<Mood
									defaultType="user"
									maxWidth
									p={r}
									school={{ abbrev: school.abbrev }}
								/>
							),
						}
					: null,
				{ value: fmtNil(r.ask), sortValue: r.ask },
				...(r.transfer ? [r.transfer.year] : []),
				{
					value: actions,
					classNames: "d-flex align-items-center gap-2",
					searchValue:
						r.committed?.abbrev ?? (onList ? "Negotiate" : "Recruit"),
				},
			],
		};
	};
	const askingForIndex = cols.findIndex((col) => col.key === "Asking For");
	const listRows = shown.filter((r) => r.priority !== undefined).map(toRow);
	const classRows = shown.filter((r) => r.priority === undefined).map(toRow);

	return (
		<>
			{negotiateRecruit ? (
				<NegotiationModal
					key={negotiateRecruit.pid}
					recruit={negotiateRecruit}
					school={school}
					nilLeft={nilLeft}
					portal={portal}
					week={week}
					onHide={() => setNegotiatePid(undefined)}
				/>
			) : null}

			<MoreLinks type="recruiting" page="recruiting" />

			<div className="mb-3">
				You currently have <b>{school.open}</b> open scholarships and{" "}
				<b className={nilLeft > 0 ? "text-success" : undefined}>
					{fmtNil(nilLeft)}
				</b>{" "}
				of NIL left. <AdMove pct={school.adMove} />{" "}
				<HelpPopover title="NIL">
					{portal
						? `Your athletic director's yearly NIL budget for returning players, recruits and transfers: ${fmtNil(school.nilBudget)}.`
						: `Your NIL for this class, a share of your athletic director's yearly budget: ${fmtNil(school.nilBudget)}.`}
				</HelpPopover>
			</div>

			<p>
				{portal ? (
					<>
						Round: <b>{Math.min(portal.rounds, portal.round + 1)}</b> of{" "}
						{portal.rounds}.{" "}
					</>
				) : over ? null : (
					<>
						Week: <b>{week}</b> of {lastWeek}.{" "}
					</>
				)}
				Official visits: <b>{school.visitsUsed}</b> of {school.visitsMax}.{" "}
				<HelpPopover title="Recruiting">
					Your list is where your recruiting goes each week, split by priority:
					the higher, the faster he warms to you and the sharper your scouting
					of him.{" "}
					{portal
						? "The portal closes at the preseason."
						: "Commits sign on signing day, after the season."}
				</HelpPopover>
			</p>

			<div className="d-flex flex-wrap align-items-center mb-3 gap-2">
				<button
					className="btn btn-secondary"
					onClick={() => setOnlyAffordable((x) => !x)}
				>
					{onlyAffordable
						? "Show players with any asking price"
						: "Show players you can afford now"}
				</button>
				<div className="form-check form-switch mb-0 ms-1">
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

			{latest ? (
				<div className="mb-3">
					<b>
						{portal
							? latest.week === 0
								? "Portal opened"
								: latest.week > lastWeek
									? "Portal closed"
									: `Round ${Math.round(latest.week / portal.weeksPerRound)}`
							: latest.week > lastWeek
								? "Signing day"
								: `Week ${latest.week}`}
						:
					</b>
					<ul className="mb-0">
						{latest.lines.map((line, j) => (
							<li key={j}>{line}</li>
						))}
					</ul>
				</div>
			) : null}

			{gameSimInProgress ? (
				<p className="text-danger">Stop game simulation to make offers.</p>
			) : null}

			<h2>
				Your list{" "}
				<span className="text-body-secondary fs-6">
					{targets.length} of {props.maxTargets}
				</span>
			</h2>
			{listRows.length > 0 ? (
				<DataTable
					cols={cols}
					defaultSort={[askingForIndex, "desc"]}
					defaultStickyCols={window.mobile ? 0 : 1}
					name={portal ? "TransferPortalList" : "RecruitingList"}
					rows={listRows}
				/>
			) : (
				<p>Recruit players from the {portal ? "portal" : "class"} below.</p>
			)}

			<h2 className="mt-3">
				{portal ? "Transfer portal" : `Class of ${props.season + 1}`}
			</h2>
			<DataTable
				cols={cols}
				defaultSort={[askingForIndex, "desc"]}
				defaultStickyCols={window.mobile ? 0 : 1}
				name={portal ? "TransferPortal" : "Recruiting"}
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
