import { useState } from "react";
import { helpers } from "../util/helpers.ts";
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
import {
	PRIORITY_LABELS,
	RecruitPanel,
	recruitAct,
	Standing,
	type RecruitingProps,
	type RecruitRow,
	type RecruitSchool,
} from "../components/RecruitPanel.tsx";
import { getCols } from "../../common/getCols.ts";
import { highSchoolText } from "../../common/highSchools.ts";
import { sameRegion } from "../../common/college.ts";
import { useLocal } from "../util/local.ts";
import type { RecruitPriority } from "../../common/collegeTypes.ts";

// Recruiting on a pro league's college level (worker/core/collegeLevel/
// recruiting.ts), laid out like BBGM's Free Agents page (FreeAgents.tsx):
// the high school class, or the transfer portal in the offseason, with each
// player's mood about your school and his NIL ask. Recruit puts him on your
// list (where your weekly effort and scouting go, split by priority);
// Negotiate is BBGM's negotiation window, with NIL offers and an official
// visit.

type Props = RecruitingProps;
type Recruit = RecruitRow;
type SchoolInfo = RecruitSchool;
const act = recruitAct;

const widthStyle = { maxWidth: 575 };

// Suggested targets: up to this many, with at least this shot (%).
const NUM_SUGGESTED = 10;
const SUGGESTED_SHOT = 50;

const POSITIONS = ["PG", "SG", "G", "GF", "SF", "F", "PF", "FC", "C"];

// BBGM's negotiation window (NegotiationModal.tsx): NIL offers, each with
// his odds of picking you, plus an official visit.
const NegotiationModal = ({
	recruit,
	school,
	portal,
	week,
	maxTargets,
	listCount,
	onHide,
}: {
	recruit: Recruit;
	school: SchoolInfo;
	portal: Props["portal"];
	week: number | undefined;
	maxTargets: number;
	listCount: number;
	onHide: () => void;
}) => {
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
				</div>
				<RecruitPanel
					recruit={recruit}
					school={school}
					portal={portal}
					week={week}
					maxTargets={maxTargets}
					listCount={listCount}
					onPull={onHide}
				/>
			</Modal.Body>
		</Modal>
	);
};

const RecruitingSchool = (props: Props) => {
	const [negotiatePid, setNegotiatePid] = useState<number | undefined>();
	const [onlyAffordable, setOnlyAffordable] = useState(false);
	// Filters on the class (or portal) and the suggested targets.
	const [posFilter, setPosFilter] = useState("");
	const [starsFilter, setStarsFilter] = useState(0);
	const [homeFilter, setHomeFilter] = useState<"" | "state" | "region">("");
	const [shotFilter, setShotFilter] = useState(0);
	const [allWeeks, setAllWeeks] = useState(false);
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const { school, recruits, week, lastWeek, portal } = props;

	// Following, with no school: the whole class (or portal), read only.
	const coach = school !== undefined;
	const over = week === undefined;
	const nilLeft = school ? school.nilBudget - school.nilPledged : 0;
	const targets = recruits.filter((r) => r.priority !== undefined);
	const negotiateRecruit = recruits.find((r) => r.pid === negotiatePid);
	const latest = school?.digest[0];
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

	const standingCol = coach
		? ({
				title: "Standing",
				desc: "Your place among the schools after him",
				sortType: "number",
			} satisfies Col)
		: ({
				title: "Standing",
				desc: "The school in the lead, or where he's committed",
			} satisfies Col);
	const draftCol = {
		title: "Draft",
		desc: "Projected draft year, when a mock draft has him",
		sortType: "number",
	} satisfies Col;
	const shotCol = {
		title: "Shot",
		desc: "Your odds when he decides if you go after him (High priority if he isn't on your list, an offer at his ask)",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	} satisfies Col;
	const notesCol = {
		title: "Notes",
		desc: "What's next with him",
	} satisfies Col;
	const starsCol = {
		title: "Stars",
		desc: "Recruiting rating (class rank)",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	} satisfies Col;
	const homeCol = { title: "Home", desc: "Hometown" } satisfies Col;
	const highSchoolCol = { title: "High School" } satisfies Col;
	const colNames = coach
		? [
				"Name",
				...(window.mobile
					? [standingCol, shotCol, "Actions", notesCol, "Asking For"]
					: []),
				"Pos",
				"Age",
				"Ovr",
				"Pot",
				...(portal
					? ["stat:min", "stat:pts", "stat:trb", "stat:ast", "stat:per"]
					: [starsCol, homeCol, highSchoolCol]),
				...(window.mobile ? [] : [standingCol]),
				"Mood",
				...(window.mobile ? [] : [shotCol, notesCol]),
				draftCol,
				...(window.mobile ? [] : ["Asking For"]),
				...(portal ? ["Exp"] : []),
				...(window.mobile ? [] : ["Actions"]),
			]
		: [
				"Name",
				...(window.mobile ? [standingCol, draftCol] : []),
				"Pos",
				"Age",
				"Ovr",
				"Pot",
				...(portal
					? ["stat:min", "stat:pts", "stat:trb", "stat:ast", "stat:per"]
					: [starsCol, homeCol, highSchoolCol]),
				...(window.mobile ? [] : [standingCol, notesCol, draftCol]),
				...(window.mobile ? [notesCol] : []),
				"Asking For",
				...(portal ? ["Exp"] : []),
			];
	const cols = getCols(colNames, {
		...(coach
			? {
					Ovr: { desc: "Overall rating, as well as you've scouted him" },
					Pot: { desc: "Potential rating, as well as you've scouted him" },
				}
			: {}),
		"Asking For": { desc: "NIL a year" },
		Exp: { title: "Yr", desc: "Class next season", sortType: undefined },
		Actions: { width: "1px" },
	});

	const shown = recruits.filter(
		(r) =>
			r.priority !== undefined ||
			((!onlyAffordable || r.ask <= nilLeft || r.offer !== undefined) &&
				(posFilter === "" || r.ratings.pos === posFilter) &&
				(starsFilter === 0 || r.stars >= starsFilter) &&
				(homeFilter === "" ||
					!school ||
					(r.state !== undefined &&
						(homeFilter === "state"
							? r.state === school.state
							: sameRegion(r.state, school.state)))) &&
				(shotFilter === 0 || (r.shot ?? 0) >= shotFilter)),
	);

	// Quick hitters: what's next with him.
	const roundOf = (wk: number) =>
		portal ? `round ${Math.ceil(wk / portal.weeksPerRound)}` : `wk ${wk}`;
	const notesFor = (r: Recruit) => {
		const notes: string[] = [];
		if (r.committedToYou || over) {
			return notes;
		}
		const onList = r.priority !== undefined;
		if (coach && onList && r.offer === undefined) {
			notes.push("Needs an offer");
		}
		if (r.committed === undefined) {
			notes.push(
				week !== undefined && r.ready <= week
					? "Deciding now"
					: `Decides ${roundOf(r.ready)}`,
			);
		}
		if (r.visitWeek !== undefined) {
			notes.push(
				week !== undefined && r.visitWeek <= week
					? "Visited"
					: `Visit ${roundOf(r.visitWeek)}`,
			);
		}
		return notes;
	};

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
							<span className="text-success text-nowrap">
								Offered {fmtNil(r.offer)}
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
		const standing = <Standing r={r} />;
		const moodCell =
			r.mood && school
				? {
						searchValue: wrappedMood({ defaultType: "user", p: r })
							?.searchValue,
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
		const notes = notesFor(r);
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
			"High School": {
				value: r.highSchool ? (
					<span className="text-nowrap" title={highSchoolText(r.highSchool)}>
						{r.highSchool.name}
					</span>
				) : null,
				sortValue: r.highSchool?.name ?? "",
				searchValue: r.highSchool ? highSchoolText(r.highSchool) : "",
			},
			Standing: {
				value: standing,
				sortValue: r.committedToYou ? 0 : r.committed ? 1000 : (r.place ?? 999),
				searchValue: r.committed?.abbrev ?? leader?.abbrev,
			},
			Mood: moodCell,
			Notes: {
				value: <span className="text-nowrap">{notes.join(", ")}</span>,
				searchValue: notes.join(", "),
				sortValue: notes.join(", "),
			},
			Shot:
				r.shot === undefined
					? null
					: {
							value: r.shot < 1 ? "<1%" : `${r.shot}%`,
							sortValue: r.shot,
							searchValue: r.shot,
						},
			Draft: r.draft
				? {
						value: (
							<span
								className="text-nowrap"
								title={`Pick ${r.draft.pick} (${r.draft.text})`}
							>
								{r.draft.year}
							</span>
						),
						sortValue: r.draft.year + r.draft.pick / 1000,
						searchValue: `${r.draft.year} ${r.draft.text}`,
					}
				: null,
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
	const classShown = shown.filter((r) => r.priority === undefined);
	const classRows = classShown.map(toRow);
	// The best kids you have a real shot at, not on your list yet.
	const suggestedRows =
		over || !coach
			? []
			: classShown
					.filter(
						(r) =>
							r.committed === undefined &&
							(r.shot ?? 0) >= SUGGESTED_SHOT &&
							r.ask <= nilLeft,
					)
					.sort((a, b) => a.rank - b.rank)
					.slice(0, NUM_SUGGESTED)
					.map(toRow);
	const positions = POSITIONS.filter((pos) =>
		recruits.some((r) => r.ratings.pos === pos),
	);
	const filterSelect = (
		label: string,
		value: string | number,
		onChange: (value: string) => void,
		options: [string | number, string][],
	) => (
		<select
			className="form-select w-auto"
			aria-label={label}
			title={label}
			value={value}
			onChange={(event) => onChange(event.target.value)}
		>
			{options.map(([key, text]) => (
				<option key={key} value={key}>
					{text}
				</option>
			))}
		</select>
	);
	const filters = (
		<div className="d-flex flex-wrap gap-2 mb-3">
			{filterSelect("Position", posFilter, setPosFilter, [
				["", "All positions"],
				...positions.map((pos) => [pos, pos] as [string, string]),
			])}
			{portal
				? null
				: filterSelect("Stars", starsFilter, (x) => setStarsFilter(Number(x)), [
						[0, "All stars"],
						[5, "5 stars"],
						[4, "4+ stars"],
						[3, "3+ stars"],
					])}
			{school
				? filterSelect(
						"Home",
						homeFilter,
						(x) => setHomeFilter(x as typeof homeFilter),
						[
							["", "Anywhere"],
							["state", `From ${school.state}`],
							["region", "Your region"],
						],
					)
				: null}
			{school
				? filterSelect("Shot", shotFilter, (x) => setShotFilter(Number(x)), [
						[0, "Any shot"],
						[25, "Shot 25%+"],
						[50, "Shot 50%+"],
						[75, "Shot 75%+"],
					])
				: null}
		</div>
	);

	return (
		<>
			{negotiateRecruit && school ? (
				<NegotiationModal
					key={negotiateRecruit.pid}
					recruit={negotiateRecruit}
					school={school}
					portal={portal}
					week={week}
					maxTargets={props.maxTargets}
					listCount={targets.length}
					onHide={() => setNegotiatePid(undefined)}
				/>
			) : null}

			<MoreLinks type="recruiting" page="recruiting" />

			{school ? (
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
					<b>{school.open}</b> open scholarship{school.open === 1 ? "" : "s"}{" "}
					and{" "}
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
			) : null}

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
				{school ? (
					<>
						Official visits: <b>{school.visitsUsed}</b> of {school.visitsMax}
						.{" "}
					</>
				) : null}
				{school ? (
					<HelpPopover title="Recruiting">
						Your list is where your recruiting goes each week, split by
						priority: the higher, the faster he warms to you and the sharper
						your scouting of him.{" "}
						{portal
							? "The portal closes at the preseason."
							: "Commits sign on signing day, after the season."}
					</HelpPopover>
				) : null}
			</p>

			{school ? (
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
			) : null}

			{school && latest ? (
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

			{coach && gameSimInProgress ? (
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
					{coach ? (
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
									name={portal ? "TransferPortalTargets" : "RecruitingTargets"}
									rows={listRows}
								/>
							) : (
								<p>
									Recruit players from the {portal ? "portal" : "class"} below.
								</p>
							)}
						</>
					) : null}

					<div className={coach ? "mt-3" : undefined}>{filters}</div>
					{suggestedRows.length > 0 ? (
						<>
							<h2>Suggested targets</h2>
							<DataTable
								cols={cols}
								defaultSort={[
									portal ? colIndex("Ovr") : colIndex("Stars"),
									"desc",
								]}
								defaultStickyCols={window.mobile ? 0 : 1}
								name={
									portal ? "TransferPortalSuggested" : "RecruitingSuggested"
								}
								rows={suggestedRows}
							/>
						</>
					) : null}
					<h2 className="mt-3">
						{portal ? "Transfer portal" : `Class of ${props.season}`}
					</h2>
					<DataTable
						cols={cols}
						defaultSort={
							portal ? [colIndex("Ovr"), "desc"] : [colIndex("Stars"), "desc"]
						}
						defaultStickyCols={window.mobile ? 0 : 1}
						name={portal ? "TransferPortalPlayers" : "RecruitingClass"}
						pagination
						rows={classRows}
					/>
				</>
			)}
		</>
	);
};

export default RecruitingSchool;
