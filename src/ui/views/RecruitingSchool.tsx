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
				<div className="mb-3" style={widthStyle}>
					{recruit.wants.length > 0 ? (
						<div>Wants: {recruit.wants.join(", ")}</div>
					) : null}
					{week !== undefined && recruit.committed === undefined ? (
						<div>
							Ready to commit:{" "}
							{recruit.ready <= week
								? "now"
								: portal
									? `round ${Math.ceil(recruit.ready / portal.weeksPerRound)}`
									: `week ${recruit.ready}`}
						</div>
					) : null}
					{recruit.offer === undefined && recruit.place === 1 && !over ? (
						<div className="text-warning">
							He won't commit to you without an offer.
						</div>
					) : null}
				</div>
				{recruit.schools.length > 0 ? (
					<table className="table table-sm table-nonfluid mb-3">
						<thead>
							<tr>
								<th>School</th>
								<th className="text-end" title="Odds he picks each school">
									Odds
								</th>
							</tr>
						</thead>
						<tbody>
							{recruit.schools.map((x) => (
								<tr key={x.tid} className={clsx({ "fw-bold": x.you })}>
									<td>
										<a
											href={helpers.leagueUrl([
												"roster",
												`${x.abbrev}_${x.tid}`,
											])}
										>
											{x.abbrev}
										</a>
										{recruit.committed?.tid === x.tid ? " (committed)" : null}
									</td>
									<td className="text-end">{x.pct < 1 ? "<1" : x.pct}%</td>
								</tr>
							))}
						</tbody>
					</table>
				) : null}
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

const RecruitingSchool = (props: Props) => {
	const [negotiatePid, setNegotiatePid] = useState<number | undefined>();
	const [onlyAffordable, setOnlyAffordable] = useState(false);
	const [allWeeks, setAllWeeks] = useState(false);
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const { school, recruits, week, lastWeek, portal } = props;

	if (!school) {
		return (
			<>
				<p>
					<a href={helpers.leagueUrl(["new_team", "college"])}>
						Pick the school you coach
					</a>
					.
				</p>
			</>
		);
	}

	const over = week === undefined;
	const nilLeft = school.nilBudget - school.nilPledged;
	const targets = recruits.filter((r) => r.priority !== undefined);
	const negotiateRecruit = recruits.find((r) => r.pid === negotiatePid);
	const latest = school.digest[0];
	const weekLabel = (wk: number) =>
		portal
			? wk === 0
				? "Portal opened"
				: wk > lastWeek
					? "Portal closed"
					: `Round ${Math.round(wk / portal.weeksPerRound)}`
			: wk > lastWeek
				? "Signing day"
				: `Week ${wk}`;

	const standingCol = {
		title: "Standing",
		desc: "Your place among the schools after him",
		sortType: "number",
	} satisfies Col;
	const starsCol = {
		title: "Stars",
		desc: "Recruiting rating (class rank)",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	} satisfies Col;
	const homeCol = { title: "Home", desc: "Hometown" } satisfies Col;
	const colNames = [
		"Name",
		...(window.mobile ? [standingCol, "Actions", "Asking For"] : []),
		"Pos",
		"Age",
		"Ovr",
		"Pot",
		...(portal
			? ["stat:min", "stat:pts", "stat:trb", "stat:ast", "stat:per"]
			: [starsCol, homeCol]),
		...(window.mobile ? [] : [standingCol]),
		"Mood",
		...(window.mobile ? [] : ["Asking For"]),
		...(portal ? ["Exp"] : []),
		...(window.mobile ? [] : ["Actions"]),
	];
	const cols = getCols(colNames, {
		Ovr: { desc: "Overall rating, as well as you've scouted him" },
		Pot: { desc: "Potential rating, as well as you've scouted him" },
		"Asking For": { desc: "NIL a year" },
		Exp: { title: "Yr", desc: "Class next season", sortType: undefined },
		Actions: { width: "1px" },
	});

	const shown = recruits.filter(
		(r) => !onlyAffordable || r.ask <= nilLeft || r.offer !== undefined,
	);

	const toRow = (r: Recruit): DataTableRow<"player"> => {
		const onList = r.priority !== undefined;
		const actions = (
			<>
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

		const leader = r.schools[0];
		const standing = r.committedToYou ? (
			<span className="text-success fw-bold">Committed</span>
		) : r.committed ? (
			<span className="text-nowrap">
				Committed to{" "}
				<a
					href={helpers.leagueUrl([
						"roster",
						`${r.committed.abbrev}_${r.committed.tid}`,
					])}
				>
					{r.committed.abbrev}
				</a>
			</span>
		) : r.place === undefined ? null : (
			<span
				className={clsx("text-nowrap", { "text-success": r.place === 1 })}
				title={
					r.place === 1 && r.offer === undefined
						? "He won't commit to you without an offer"
						: undefined
				}
			>
				{helpers.ordinal(r.place)} of {r.suitors}
				{r.place > 1 && leader ? (
					<>
						,{" "}
						<a
							href={helpers.leagueUrl([
								"roster",
								`${leader.abbrev}_${leader.tid}`,
							])}
						>
							{leader.abbrev}
						</a>{" "}
						leads
					</>
				) : null}
			</span>
		);
		const moodCell = r.mood
			? {
					searchValue: wrappedMood({ defaultType: "user", p: r })?.searchValue,
					sortValue: wrappedMood({ defaultType: "user", p: r })?.sortValue,
					value: (
						<Mood
							defaultType="user"
							maxWidth
							p={r}
							school={{ abbrev: school.abbrev }}
						/>
					),
				}
			: null;
		const cells: Record<string, DataTableRow["data"][number]> = {
			Name: wrappedPlayerNameLabels({
				pid: r.pid,
				injury: r.injury,
				skills: r.ratings.skills,
				defaultWatch: r.watch,
				firstName: r.firstName,
				lastName: r.lastName,
			}),
			Pos: r.ratings.pos,
			Age: r.age,
			Ovr: { value: r.ratings.ovr, title: `${r.scouted}% scouted` },
			Pot: { value: r.ratings.pot, title: `${r.scouted}% scouted` },
			"stat:min": r.stats ? helpers.roundStat(r.stats.min, "min") : null,
			"stat:pts": r.stats ? helpers.roundStat(r.stats.pts, "pts") : null,
			"stat:trb": r.stats ? helpers.roundStat(r.stats.trb, "trb") : null,
			"stat:ast": r.stats ? helpers.roundStat(r.stats.ast, "ast") : null,
			"stat:per": r.stats ? helpers.roundStat(r.stats.per, "per") : null,
			Stars: {
				value: (
					<span title={`#${r.rank} in the class`}>
						<Stars stars={r.stars} />
					</span>
				),
				sortValue: -r.rank,
				searchValue: r.stars,
			},
			Home: {
				value: (
					<span className="d-flex align-items-center gap-1 text-nowrap">
						<CountryFlag country={r.bornLoc} />
						{r.state ?? ""}
					</span>
				),
				sortValue: r.state ?? r.bornLoc,
				searchValue: r.bornLoc,
			},
			Standing: {
				value: standing,
				sortValue: r.committedToYou ? 0 : r.committed ? 1000 : (r.place ?? 999),
				searchValue: r.committed?.abbrev ?? leader?.abbrev,
			},
			Mood: moodCell,
			"Asking For": { value: fmtNil(r.ask), sortValue: r.ask },
			Exp: r.transfer?.year ?? null,
			Actions: {
				value: actions,
				classNames: "d-flex align-items-center gap-2",
				searchValue: onList ? "Negotiate" : "Recruit",
				sortValue: onList ? "Negotiate" : "Recruit",
			},
		};

		return {
			key: r.pid,
			metadata: {
				type: "player",
				pid: r.pid,
				season: props.season,
				playoffs: "regularSeason",
			},
			classNames: { "table-success": r.committedToYou },
			data: cols.map((col) => cells[col.key ?? col.title]),
		};
	};
	const colIndex = (key: string) =>
		cols.findIndex((col) => (col.key ?? col.title) === key);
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
				You currently have{" "}
				{portal ? null : (
					<>
						<b>{school.commits}</b> commit{school.commits === 1 ? "" : "s"}
						{school.classRank !== undefined ? (
							<>
								{" "}
								(
								<a href={helpers.leagueUrl(["recruiting_classes"])}>
									#{school.classRank} class
								</a>
								)
							</>
						) : null}{" "}
						for{" "}
					</>
				)}
				<b>{school.open}</b> open scholarship{school.open === 1 ? "" : "s"} and{" "}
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
					{(allWeeks ? school.digest : [latest]).map((entry) => (
						<div key={entry.week}>
							<b>{weekLabel(entry.week)}:</b>
							<ul className="mb-1">
								{entry.lines.map((line, j) => (
									<li key={j}>{line}</li>
								))}
							</ul>
						</div>
					))}
					{school.digest.length > 1 ? (
						<button
							type="button"
							className="btn btn-link p-0"
							onClick={() => setAllWeeks((x) => !x)}
						>
							{allWeeks ? "Show only the latest" : "Show all weeks"}
						</button>
					) : null}
				</div>
			) : null}

			{gameSimInProgress ? (
				<p className="text-danger">Stop game simulation to make offers.</p>
			) : null}

			{!portal && recruits.length === 0 ? (
				<p>
					The class of{" "}
					{latest && latest.week > lastWeek ? props.season + 1 : props.season}{" "}
					arrives when the regular season starts.
				</p>
			) : (
				<>
					<h2>
						Your list{" "}
						<span className="text-body-secondary fs-6">
							{targets.length} of {props.maxTargets}
						</span>
					</h2>
					{listRows.length > 0 ? (
						<DataTable
							cols={cols}
							defaultSort={[colIndex("Standing"), "asc"]}
							defaultStickyCols={window.mobile ? 0 : 1}
							name={portal ? "TransferPortalList" : "RecruitingList"}
							rows={listRows}
						/>
					) : (
						<p>Recruit players from the {portal ? "portal" : "class"} below.</p>
					)}

					<h2 className="mt-3">
						{portal ? "Transfer portal" : `Class of ${props.season}`}
					</h2>
					<DataTable
						cols={cols}
						defaultSort={
							portal ? [colIndex("Ovr"), "desc"] : [colIndex("Stars"), "desc"]
						}
						defaultStickyCols={window.mobile ? 0 : 1}
						name={portal ? "TransferPortal" : "Recruiting"}
						pagination
						rows={classRows}
					/>
				</>
			)}
		</>
	);
};

export default RecruitingSchool;
