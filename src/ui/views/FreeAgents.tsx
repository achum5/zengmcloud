import { Fragment, useEffect, useState } from "react";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { PHASE, PHASE_TEXT } from "../../common/constants.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { toWorker } from "../util/toWorker.ts";
import { getCols } from "../../common/getCols.ts";
import { useLocal } from "../util/local.ts";
import type { Phase, View } from "../../common/types.ts";
import { wrappedMood } from "../components/Mood.tsx";
import {
	wrappedContractAmount,
	wrappedContractExp,
} from "../components/contract.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedCurrency } from "../components/wrappedCurrency.ts";
import { range } from "../../common/utils.ts";
import type { DropdownOption } from "../hooks/useDropdownOptions.tsx";
import type { FreeAgentTransaction } from "../../worker/views/freeAgents.ts";
import {
	type DataTableHandle,
	type DataTableRow,
} from "../components/DataTable/index.tsx";
import { NegotiateButtons } from "../components/NegotiateButtons.tsx";
import { SalaryCapInfo } from "../components/SalaryCapInfo.tsx";
import { RosterSalarySummary } from "../components/RosterSalarySummary.tsx";
import {
	NegotiationModal,
	useNegotiationModal,
} from "../components/NegotiationModal.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import { canSignFreeAgentsInPhase } from "../../common/transactionPhases.ts";
import type { Col } from "../components/DataTable/index.tsx";
import { CountryFlag } from "../components/CountryFlag.tsx";
import { HelpPopover } from "../components/HelpPopover.tsx";
import { fmtNil, Stars } from "../components/CollegeNil.tsx";
import {
	PRIORITY_LABELS,
	RecruitPanel,
	recruitAct,
	Standing,
	type RecruitRow,
} from "../components/RecruitPanel.tsx";
import type { CollegeNegotiation } from "../components/NegotiationModal.tsx";
import type { RecruitPriority } from "../../common/collegeTypes.ts";
import {
	POS_GROUP_SIZES,
	posGroup,
	type PosGroup,
} from "../../common/college.ts";

const useSeasonsFreeAgents = () => {
	const { phase, season, startingSeason } = useLocal([
		"phase",
		"season",
		"startingSeason",
	]);

	// Decrease season by 1, since "free agent season" starts in the previous calendar year
	const minFreeAgencySeason = startingSeason - 1;

	// These are 1 lower than you'd expect, because there's also a "current" entry added below
	const maxFreeAgencySeason = phase >= PHASE.PLAYOFFS ? season - 1 : season - 2;

	const options: DropdownOption[] = range(
		minFreeAgencySeason,
		maxFreeAgencySeason + 1,
	).map((freeAgencySeason) => {
		let label;
		if (freeAgencySeason >= -10 && freeAgencySeason < 10) {
			label = `${freeAgencySeason}-${freeAgencySeason + 1}`;
		} else {
			label = `${freeAgencySeason}-${String((freeAgencySeason + 1) % 100).padStart(2, "0")}`;
		}

		return {
			key: freeAgencySeason,
			label,
		};
	});

	options.push({
		key: "current",
		label: "Current",
	});

	options.reverse();

	return options;
};

const signedFreeAgentWrapped = (
	freeAgentTransaction: FreeAgentTransaction & {
		abbrev: string;
		date?: string;
	},
	freeAgencySeason: number,
	season: number | "current",
	phase: Phase,
) => {
	let rosterSeason;

	if (season === "current" && phase >= PHASE.PLAYOFFS) {
		// Link to current season roster, because there is no next season roster
		rosterSeason = freeAgencySeason;
	} else {
		// Link to next season roster, because freeAgencySeason starts after the regular season ends
		rosterSeason = freeAgencySeason + 1;
	}

	// The day he signed on the NBA calendar, else the phase.
	const when =
		freeAgentTransaction.date !== undefined
			? formatGameDate(freeAgentTransaction.date, "monthDay")
			: PHASE_TEXT[freeAgentTransaction.phase];
	const text = `${freeAgentTransaction.abbrev}, ${when}`;

	return {
		value: (
			<>
				<a
					href={helpers.leagueUrl([
						"roster",
						`${freeAgentTransaction.abbrev}_${freeAgentTransaction.tid}`,
						rosterSeason,
					])}
				>
					{freeAgentTransaction.abbrev}
				</a>
				, {when}
			</>
		),
		searchValue: text,
		sortValue: text,
	};
};

// One resolved item in the FA day results panel. Contested signings show the
// full roll: every team's mood, odds, and 1-100 band, plus where it landed.
const FaResultItem = ({ item }: { item: FaDayResultItemType }) => {
	if (item.type === "refused") {
		return (
			<div className="text-body-secondary">
				{item.name} refused to negotiate with {item.abbrev}
			</div>
		);
	}
	if (item.type === "ineligible") {
		return (
			<div className="text-body-secondary">
				{item.abbrev} couldn't afford {item.name}
			</div>
		);
	}
	if (item.type === "choice") {
		// Old realistic-mode signings: not shown.
		return null;
	}
	if (item.type === "unopposed") {
		return (
			<div>
				<a href={helpers.leagueUrl(["player", item.pid])}>{item.name}</a> →{" "}
				{item.abbrev} unopposed,{" "}
				{helpers.formatCurrency(item.amount / 1000, "M")} thru {item.exp}
			</div>
		);
	}
	return (
		<div className="mb-2">
			<div>
				<a href={helpers.leagueUrl(["player", item.pid])}>{item.name}</a> →{" "}
				<b>
					{item.teams.find((t) => t.tid === item.winnerTid)?.abbrev ?? "???"}
				</b>
				, {helpers.formatCurrency(item.amount / 1000, "M")} thru {item.exp} ·
				rolled <b>{item.roll}</b>
			</div>
			{item.teams.map((t) => (
				<div
					key={t.tid}
					className={
						t.tid === item.winnerTid ? "text-success" : "text-body-secondary"
					}
				>
					{t.abbrev} · mood {t.mood >= 0 ? "+" : ""}
					{t.mood} · {t.oddsPct}% · {t.lo}–{t.hi}
					{t.tid === item.winnerTid ? " ✓" : ""}
				</div>
			))}
		</div>
	);
};

type FaBoardProps = NonNullable<View<"freeAgents">["faBoard"]>;
type FaDayResultItemType = NonNullable<
	FaBoardProps["results"]
>["items"][number];

// The team's ranked free-agent board plus the last day's transparent results.
const FaBoardPanel = ({
	board,
	faBoard,
	players,
	canAfford,
	onMove,
	onRemove,
	readOnly,
}: {
	board: number[];
	faBoard: FaBoardProps;
	players: any[];
	canAfford: (p: any) => boolean;
	onMove: (pid: number, dir: -1 | 1) => void;
	onRemove: (pid: number) => void;
	readOnly: boolean;
}) => {
	const playerByPid = new Map(players.map((p) => [p.pid, p]));
	const results = faBoard.results;

	return (
		<div className="row mb-3">
			{readOnly && board.length === 0 ? null : (
				<div className="col-md-6 mb-3 mb-md-0">
					<h3>Board</h3>
					{board.length === 0 ? (
						<p className="text-body-secondary mb-0">
							Rank up to {faBoard.numSlots} free agents. Boards resolve when
							everyone readies up for the next day.
						</p>
					) : (
						<ul className="list-unstyled mb-0">
							{board.map((pid, i) => {
								const p = playerByPid.get(pid);
								return (
									<li
										key={pid}
										className="d-flex align-items-center gap-2 mb-1"
									>
										<span
											className="text-body-secondary text-end"
											style={{ width: 22 }}
										>
											{i + 1}.
										</span>
										{readOnly ? null : (
											<div className="btn-group">
												<button
													type="button"
													className="btn btn-xs btn-light-bordered"
													disabled={i === 0}
													onClick={() => onMove(pid, -1)}
													title="Move up"
												>
													▲
												</button>
												<button
													type="button"
													className="btn btn-xs btn-light-bordered"
													disabled={i === board.length - 1}
													onClick={() => onMove(pid, 1)}
													title="Move down"
												>
													▼
												</button>
											</div>
										)}
										{p ? (
											<a href={helpers.leagueUrl(["player", pid])}>
												{p.firstName} {p.lastName}
											</a>
										) : (
											<span className="text-body-secondary">Signed/gone</span>
										)}
										{p ? (
											<span className="text-body-secondary">
												{helpers.formatCurrency(p.contract.amount, "M")}
											</span>
										) : null}
										{p && !p.mood?.user?.willing ? (
											<span className="badge text-bg-danger">Won't sign</span>
										) : p && !canAfford(p) ? (
											<span className="badge text-bg-danger">Can't afford</span>
										) : null}
										{readOnly ? null : (
											<button
												type="button"
												className="btn btn-xs btn-light-bordered"
												onClick={() => onRemove(pid)}
												title="Remove"
											>
												✕
											</button>
										)}
									</li>
								);
							})}
						</ul>
					)}
				</div>
			)}
			{results ? (
				<div className="col-md-6">
					<h3>
						Last day results{" "}
						<span className="text-body-secondary fs-6">
							({results.daysLeft} days left)
						</span>
					</h3>
					{results.items.length === 0 ? (
						<p className="text-body-secondary mb-0">No board signings.</p>
					) : (
						results.items.map((item, i) => <FaResultItem key={i} item={item} />)
					)}
				</div>
			) : null}
		</div>
	);
};

// The college level's Recruiting (the Transfer Portal in its weeks): the
// recruiting board as Free Agents (worker views/freeAgents.ts).
type CollegeProps = Extract<View<"freeAgents">, { college: true }>;
type CollegeRecruiting = CollegeProps["recruiting"];
type CollegeSchool = NonNullable<CollegeRecruiting["school"]>;

// Suggested targets: up to this many, with at least this shot (%).
const NUM_SUGGESTED = 10;
const SUGGESTED_SHOT = 50;

const POS_GROUPS: { key: PosGroup; title: string }[] = [
	{ key: "G", title: "Guards" },
	{ key: "F", title: "Forwards" },
	{ key: "C", title: "Centers" },
];

const RECRUIT_MOOD = { signText: "sign with you" };

const roundText = (recruiting: CollegeRecruiting, wk: number) =>
	recruiting.portal
		? `round ${Math.ceil(wk / recruiting.portal.weeksPerRound)}`
		: `wk ${wk}`;

// Quick hitters: what's next with him.
const notesFor = (r: RecruitRow, recruiting: CollegeRecruiting) => {
	const { week } = recruiting;
	const notes: string[] = [];
	if (r.committedToYou || week === undefined) {
		return notes;
	}
	// (Past the last week, nothing's left to do but signing day.)
	const done = !recruiting.portal && week >= recruiting.lastWeek;
	if (r.priority !== undefined && r.offer === undefined && !done) {
		notes.push("Needs an offer");
	}
	if (r.committed === undefined) {
		notes.push(
			done
				? "Signing day"
				: r.ready <= week
					? "Deciding now"
					: `Decides ${roundText(recruiting, r.ready)}`,
		);
	}
	if (r.visitWeek !== undefined) {
		notes.push(
			r.visitWeek <= week
				? "Visited"
				: `Visit ${roundText(recruiting, r.visitWeek)}`,
		);
	}
	return notes;
};

// The best kids you have a real shot at, not on your list yet, where next
// season's roster has room for one like him.
const suggestedPids = (recruiting: CollegeRecruiting, rows: RecruitRow[]) => {
	const school = recruiting.school!;
	const nilLeft = school.nilBudget - school.nilPledged;
	const has = (group: PosGroup) =>
		school.nextSeason.filter((p) => p.group === group).length;
	const needs = new Set(
		POS_GROUPS.filter(({ key }) => has(key) < POS_GROUP_SIZES[key]).map(
			({ key }) => key,
		),
	);
	return new Set(
		recruiting.week === undefined
			? []
			: rows
					.filter(
						(r) =>
							r.priority === undefined &&
							r.committed === undefined &&
							(r.shot ?? 0) >= SUGGESTED_SHOT &&
							r.ask <= nilLeft &&
							(needs.size === 0 || needs.has(posGroup(r.ratings.pos))),
					)
					.sort((a, b) => a.rank - b.rank)
					.slice(0, NUM_SUGGESTED)
					.map((r) => r.pid),
	);
};

// The negotiation window for a recruit: NIL offers, each with his odds of
// picking you, then the rest of his recruitment.
const recruitDeal = (
	r: RecruitRow,
	recruiting: CollegeRecruiting,
	close: () => void,
): CollegeNegotiation => {
	const school = recruiting.school!;
	const { portal, week } = recruiting;
	const room = school.nilBudget - school.nilPledged + (r.offer ?? 0);
	const open = week !== undefined && r.priority !== undefined;
	return {
		p: { ...r, mood: r.mood },
		colors: school.colors,
		school: { abbrev: school.abbrev, ...RECRUIT_MOOD },
		kind: (
			<>
				<Stars stars={r.stars} />{" "}
				{r.transfer
					? `Transfer from ${r.transfer.abbrev}`
					: `#${r.rank} in the class`}
				<HelpPopover className="ms-1">
					He picks a school once he's ready and one is clearly ahead.{" "}
					{portal
						? "The portal closes at the preseason."
						: "Signing day is at the draft."}
				</HelpPopover>
			</>
		),
		nil: { budget: school.nilBudget, committed: school.nilPledged },
		options: open
			? r.offerOdds.map(({ nil, pct }) => {
					const current = r.offer === nil;
					return {
						amount: nil,
						text: `/year, ${pct}% odds he picks you`,
						highlight: nil === r.ask,
						disabledReason:
							nil > room ? "Not enough NIL left" : current ? "" : undefined,
						label: current ? "Offered" : "Offer",
						onClick: () => recruitAct({ type: "offer", pid: r.pid, nil }),
					};
				})
			: [],
		children: (
			<RecruitPanel
				recruit={r}
				school={school}
				portal={portal}
				week={week}
				maxTargets={recruiting.maxTargets}
				listCount={recruiting.listCount}
				onPull={close}
				hideOffers
			/>
		),
	};
};

// One target on your list: how hard you're after him, who he is, where you
// stand, and your offer.
const TargetRow = ({
	r,
	recruiting,
	disabled,
	onNegotiate,
}: {
	r: RecruitRow;
	recruiting: CollegeRecruiting;
	disabled: boolean;
	onNegotiate: () => void;
}) => {
	const school = recruiting.school!;
	const { week } = recruiting;
	const over = week === undefined;
	const nilLeft = school.nilBudget - school.nilPledged;
	const leader = r.schools[0];
	const canVisit =
		r.offer !== undefined &&
		r.visitWeek === undefined &&
		!r.committedToYou &&
		school.visitsUsed < school.visitsMax;
	return (
		<tr className={r.committedToYou ? "table-success" : undefined}>
			<td>
				<a href={helpers.leagueUrl(["player", r.pid])}>{r.name}</a>
				<div className="text-body-secondary small text-nowrap">
					{r.ratings.pos}, {r.ratings.ovr}/{r.ratings.pot}{" "}
					{r.transfer ? (
						`${r.transfer.year}, ${r.transfer.abbrev}`
					) : (
						<Stars stars={r.stars} />
					)}
				</div>
			</td>
			<td>
				<span className="text-wrap">
					<Standing r={r} split />
				</span>
				{r.committed || r.shot === undefined ? null : (
					<div className="text-body-secondary small text-wrap">
						{(r.place ?? 1) > 1 && leader ? (
							<>
								<span className="text-nowrap">{leader.abbrev} leads,</span>{" "}
							</>
						) : null}
						<span className="text-nowrap" title={COLLEGE_COLS.Shot!.desc}>
							{r.shot < 1 ? "<1" : r.shot}% shot
						</span>
					</div>
				)}
			</td>
			<td>
				{over ? (
					fmtNil(r.offer ?? r.ask)
				) : r.offer !== undefined ? (
					<>
						<button
							type="button"
							className="btn btn-link p-0 text-success text-nowrap"
							title="His offer"
							disabled={disabled}
							onClick={onNegotiate}
						>
							{fmtNil(r.offer)}
						</button>
						{canVisit ? (
							<div>
								<button
									type="button"
									className="btn btn-link btn-sm p-0"
									title={`Bring him in for an official visit (${school.visitsMax - school.visitsUsed} left)`}
									disabled={disabled}
									onClick={() => void recruitAct({ type: "visit", pid: r.pid })}
								>
									Visit
								</button>
							</div>
						) : r.visitWeek !== undefined ? (
							<div className="text-body-secondary small text-nowrap">
								{r.visitWeek <= week
									? "Visited"
									: `Visit ${roundText(recruiting, r.visitWeek)}`}
							</div>
						) : null}
					</>
				) : (
					<button
						type="button"
						className="btn btn-light-bordered btn-xs text-nowrap"
						disabled={disabled || r.ask > nilLeft}
						title={r.ask > nilLeft ? "Not enough NIL left" : "Offer his ask"}
						onClick={() =>
							void recruitAct({ type: "offer", pid: r.pid, nil: r.ask })
						}
					>
						Offer {fmtNil(r.ask)}
					</button>
				)}
			</td>
			{over ? null : (
				<td>
					<select
						className="form-select form-select-sm w-auto ms-auto"
						aria-label="Priority"
						title="How much of your weekly recruiting and scouting goes to him"
						value={r.priority}
						onChange={(event) => {
							const priority = Number(event.target.value);
							void recruitAct(
								priority === 0
									? { type: "remove", pid: r.pid }
									: {
											type: "priority",
											pid: r.pid,
											priority: priority as RecruitPriority,
										},
							);
						}}
					>
						{([3, 2, 1] as const).map((x) => (
							<option key={x} value={x}>
								{window.mobile
									? PRIORITY_LABELS[x].slice(0, 3)
									: PRIORITY_LABELS[x]}
							</option>
						))}
						<option value={0}>{window.mobile ? "Off" : "Off list"}</option>
					</select>
				</td>
			)}
		</tr>
	);
};

// Who's on the roster for next season so far, by where they play.
const NextSeason = ({ school }: { school: CollegeSchool }) => (
	<>
		<h3>
			Next season{" "}
			<span className="text-body-secondary fs-6">
				{school.nextSeason.length} players
			</span>
		</h3>
		<table className="table table-sm table-nonfluid">
			<tbody>
				{POS_GROUPS.map(({ key, title }) => {
					const list = school.nextSeason.filter((p) => p.group === key);
					return (
						<tr key={key}>
							<td className="text-nowrap">{title}</td>
							<td
								className={
									list.length < POS_GROUP_SIZES[key] - 1
										? "text-danger"
										: undefined
								}
							>
								{list.length}
							</td>
							<td className="text-wrap">
								{list.map((p, i) => (
									<Fragment key={p.pid}>
										{i > 0 ? ", " : null}
										<a
											className={p.commit ? "text-success" : undefined}
											title={p.commit ? "Committed to you" : undefined}
											href={helpers.leagueUrl(["player", p.pid])}
										>
											{p.lastName}
										</a>
									</Fragment>
								))}
							</td>
						</tr>
					);
				})}
			</tbody>
		</table>
	</>
);

// Your list: the board, where your weekly recruiting and scouting go (split
// by priority), who you have for next season, and what happened last week.
const RecruitingListPanel = ({
	recruiting,
	rows,
	disabled,
	onNegotiate,
}: {
	recruiting: CollegeRecruiting;
	rows: RecruitRow[];
	disabled: boolean;
	onNegotiate: (pid: number) => void;
}) => {
	const [allWeeks, setAllWeeks] = useState(false);
	const school = recruiting.school!;
	const { portal, week, lastWeek } = recruiting;
	const over = week === undefined;
	const targets = rows.filter((r) => r.priority !== undefined);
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

	return (
		<div className="row mb-3">
			<div className="col-lg-7 mb-3 mb-lg-0">
				<h3>
					Your list{" "}
					<span className="text-body-secondary fs-6">
						{targets.length} of {recruiting.maxTargets}
					</span>
				</h3>
				{targets.length === 0 ? (
					<p className="text-body-secondary mb-0">
						Recruit up to {recruiting.maxTargets} players. Your recruiting each
						week goes to them, split by priority.
					</p>
				) : (
					<div className="table-responsive">
						<table className="table table-sm table-striped align-middle mb-0">
							<thead>
								<tr>
									<th>Name</th>
									<th>Standing</th>
									<th>{over ? "NIL" : "Offer"}</th>
									{over ? null : <th className="text-end">Priority</th>}
								</tr>
							</thead>
							<tbody>
								{targets.map((r) => (
									<TargetRow
										key={r.pid}
										r={r}
										recruiting={recruiting}
										disabled={disabled}
										onNegotiate={() => onNegotiate(r.pid)}
									/>
								))}
							</tbody>
						</table>
					</div>
				)}
			</div>
			<div className="col-lg-5">
				<NextSeason school={school} />
				{latest ? (
					<>
						{(allWeeks ? school.digest : [latest]).map((entry) => (
							<div key={entry.week}>
								<h3>{weekLabel(entry.week)}</h3>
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
					</>
				) : null}
			</div>
		</div>
	);
};

// The college columns, by key.
const COLLEGE_COLS: Record<string, Col> = {
	Stars: {
		title: "Stars",
		desc: "Recruiting rating (class rank)",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	Home: { title: "Home", desc: "Hometown" },
	Standing: {
		title: "Standing",
		desc: "Your place among the schools after him",
		sortType: "number",
		align: "left",
	},
	Shot: {
		title: "Shot",
		desc: "Your odds when he decides if you go after him (High priority if he isn't on your list, an offer at his ask)",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	Notes: { title: "Notes", desc: "What's next with him" },
	Draft: {
		title: "Draft",
		desc: "Projected draft year, when a mock draft has him",
		sortType: "number",
	},
};

// Following a school, not coaching one: who's ahead for him.
const STANDING_FOLLOWING: Col = {
	title: "Standing",
	desc: "The school in the lead, or where he's committed",
};

// Another school's recruiting (its team pages' link): its place for him.
const STANDING_TEAM: Col = {
	title: "Standing",
	desc: "The school's place among the schools after him",
	sortType: "number",
	align: "left",
};

const collegeCells = (
	r: RecruitRow,
	recruiting: CollegeRecruiting,
	school: CollegeSchool | undefined,
	gameSimInProgress: boolean,
	onNegotiate: () => void,
): Record<string, DataTableRow["data"][number]> => {
	const over = recruiting.week === undefined;
	const onList = r.priority !== undefined;
	const nilLeft = school ? school.nilBudget - school.nilPledged : 0;
	const notes = notesFor(r, recruiting);
	const listFull = recruiting.listCount >= recruiting.maxTargets;
	return {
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
			value: <Standing r={r} />,
			sortValue: r.committedToYou ? 0 : r.committed ? 1000 : (r.place ?? 999),
			searchValue: r.committed?.abbrev ?? r.schools[0]?.abbrev,
		},
		Shot:
			r.shot === undefined
				? null
				: {
						value: r.shot < 1 ? "<1%" : `${r.shot}%`,
						sortValue: r.shot,
						searchValue: r.shot,
					},
		Notes: {
			// (Each note stays whole; a long line breaks between them.)
			value: (
				<span className="text-wrap">
					{notes.map((note, i) => (
						<Fragment key={note}>
							{i > 0 ? " " : null}
							<span className="text-nowrap">
								{note}
								{i < notes.length - 1 ? "," : null}
							</span>
						</Fragment>
					))}
				</span>
			),
			searchValue: notes.join(", "),
			sortValue: notes.join(", "),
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
		Exp: r.transfer?.year ?? null,
		Actions: {
			value:
				over || !school ? null : onList ? (
					<>
						{r.offer === undefined ? (
							<NegotiateButtons
								capSpace={nilLeft / 1000}
								disabled={gameSimInProgress}
								minContract={0}
								onNegotiate={onNegotiate}
								onSign={() =>
									recruitAct({ type: "offer", pid: r.pid, nil: r.ask })
								}
								signLabel="Offer"
								spectator={false}
								p={{
									pid: r.pid,
									firstName: r.firstName,
									lastName: r.lastName,
									contract: { exp: 0 },
									mood: { user: { contractAmount: r.ask } },
								}}
								willingToNegotiate
							/>
						) : (
							<>
								<button
									className="btn btn-light-bordered btn-xs"
									disabled={gameSimInProgress}
									onClick={onNegotiate}
								>
									Negotiate
								</button>
								<span className="text-success text-nowrap">
									Offered {fmtNil(r.offer)}
								</span>
							</>
						)}
					</>
				) : (
					<button
						type="button"
						className="btn btn-light-bordered btn-xs"
						disabled={listFull}
						title={
							listFull
								? `Your list is full (${recruiting.maxTargets})`
								: "Put him on your list"
						}
						onClick={() => void recruitAct({ type: "add", pid: r.pid })}
					>
						Recruit
					</button>
				),
			classNames: "d-flex align-items-center gap-2",
			searchValue: onList ? "Negotiate" : "Recruit",
			sortValue: onList ? "Negotiate" : "Recruit",
		},
	};
};

const FreeAgents = (props: View<"freeAgents">) => {
	const {
		capSpace,
		challengeNoFreeAgents,
		faBoard,
		freeAgencySeason,
		numRosterSpots,
		payroll,
		season,
		stats,
		type,
	} = props;
	const { recruiting } = props;
	// Another school's recruiting, not yours (its team pages' link): read
	// only, its place for each player it's after.
	const teamView =
		recruiting && !recruiting.school ? recruiting.team : undefined;
	// (The college page's players are its recruits, below.)
	const players = props.college ? [] : props.players;
	const recruitRows = props.college ? props.players : [];
	const [onlySuggested, setOnlySuggested] = useState(false);
	const [negotiatePid, setNegotiatePid] = useState<number | undefined>();
	const seasonsFreeAgents = useSeasonsFreeAgents();
	const [board, setBoard] = useState<number[]>(faBoard?.pids ?? []);
	const [hideRefusals, setHideRefusals] = useState(false);

	// Re-sync the local board whenever the view delivers fresh pids (already
	// pruned of signed players), so a day simming while this page is open drops
	// dead entries instead of leaving them occupying slots.
	const boardKey = JSON.stringify(faBoard?.pids ?? []);
	useEffect(() => {
		setBoard(JSON.parse(boardKey));
	}, [boardKey]);

	// Every board edit publishes to the room (fire-and-forget); the resolution
	// reads whatever the room has when the day advances.
	const updateBoard = (next: number[]) => {
		setBoard(next);
		void toWorker("main", "faBoardSet", next);
	};

	// Same affordability rule as the Sign button: under the cap (or it's a
	// min contract, or the league has no cap). Amounts here are in millions.
	const canAffordBoard = (p: any) =>
		salaryCapType === "none" ||
		p.contract.amount <= capSpace + 1 / 1000 ||
		p.contract.amount <= (minContract + 1) / 1000;

	useTitleBar({
		title: recruiting
			? recruiting.portal
				? "Transfer Portal"
				: "Recruiting"
			: "Free Agents",
		dropdown: recruiting
			? {
					// The school whose recruiting this is: yours, or any other
					// (every school when following).
					fields: [
						{
							key: "team",
							options: { type: "teams", all: recruiting.following },
							value: recruiting.team?.tid ?? "college",
						},
					],
					urlOverride: ({ team }) =>
						team === "college"
							? ["free_agents", "college"]
							: ["free_agents", "college", team],
				}
			: {
					fields: [
						{
							key: "type",
							label: "Free agent status",
							options: dropdownOptions.typeFreeAgents,
							value: type,
						},
						{
							key: "season",
							label: "Season",
							options: seasonsFreeAgents,
							value: season,
							buttons: "reverse",
						},
					],
					// (As the view's route: one dropdown serves both pages.)
					urlOverride: ({ type, season }) => ["free_agents", type, season],
				},
	});

	const {
		challengeNoRatings,
		gameSimInProgress,
		minContract,
		phase,
		salaryCapType,
		mpOnlyWatches,
		spectator,
	} = useLocal([
		"challengeNoRatings",
		"gameSimInProgress",
		"minContract",
		"phase",
		"salaryCapType",
		"mpOnlyWatches",
		"spectator",
	]);

	const [dataTableHandle, setDataTableHandle] =
		useState<DataTableHandle | null>(null);

	const negotiationModal = useNegotiationModal();

	if (!recruiting && !canSignFreeAgentsInPhase(phase) && season === "current") {
		return (
			<div>
				<MoreLinks type="freeAgents" page="free_agents" />
				<p>You're not allowed to sign free agents now.</p>
				<p>
					Free agents can only be signed before the playoffs or after players
					are re-signed.
				</p>
			</div>
		);
	}

	const askingForText = "Asking For";
	const colKeys = recruiting
		? window.mobile
			? // (A phone: where you stand and what to do with him first.)
				[
					"Name",
					"Standing",
					// (Following a school, not coaching one: the class read only.)
					...(recruiting.school ? ["Shot", "Actions"] : []),
					"Notes",
					askingForText,
					"Pos",
					"Age",
					"Ovr",
					"Pot",
					...(recruiting.portal
						? [...stats.map((stat) => `stat:${stat}`), "Exp"]
						: ["Stars", "Home"]),
					...(recruiting.school ? ["Mood"] : []),
					"Draft",
				]
			: [
					"Name",
					"Pos",
					"Age",
					"Ovr",
					"Pot",
					...(recruiting.portal
						? stats.map((stat) => `stat:${stat}`)
						: ["Stars", "Home"]),
					"Standing",
					...(recruiting.school ? ["Mood", "Shot"] : []),
					"Notes",
					"Draft",
					askingForText,
					...(recruiting.portal ? ["Exp"] : []),
					...(recruiting.school ? ["Actions"] : []),
				]
		: [
				"Name",
				"Pos",
				"Age",
				"Ovr",
				"Pot",
				"Prev Team",
				...stats.map((stat) => `stat:${stat}`),
				"Mood",
				askingForText,
				"Exp",
				"Actions",
			];
	const cols = getCols(
		colKeys.map((key) =>
			recruiting
				? ((key === "Standing" && !recruiting.school
						? teamView
							? STANDING_TEAM
							: STANDING_FOLLOWING
						: COLLEGE_COLS[key]) ?? key)
				: key,
		),
		{
			Actions: {
				width: "1px",
			},
			...(recruiting
				? {
						...(recruiting.school
							? {
									Ovr: {
										desc: "Overall rating, as well as you've scouted him",
									},
									Pot: {
										desc: "Potential rating, as well as you've scouted him",
									},
								}
							: {}),
						"Asking For": { desc: "NIL a year" },
						Exp: {
							title: "Yr",
							desc: "Class next season",
							sortType: undefined,
						},
					}
				: {}),
		},
	);

	const showShowPlayersAffordButton = salaryCapType !== "none";

	// These are used in showAffordablePlayersFilterApplied calculation every render, and then also in toggleShowAffordablePlayers when that is called
	let askingForIndex = -1;
	let askingForFilter = "";

	let showAffordablePlayersFilterApplied = false;
	if (showShowPlayersAffordButton && dataTableHandle) {
		askingForIndex = colKeys.lastIndexOf(askingForText);
		// (A school can only offer the NIL it has left.)
		if (
			recruiting ||
			(capSpace * 1000 > minContract && !challengeNoFreeAgents)
		) {
			askingForFilter = `<${capSpace}`;
		} else {
			askingForFilter = `<${minContract / 1000}`;
		}

		const enableFilters = dataTableHandle.getEnableFilters();
		if (enableFilters) {
			const filters = dataTableHandle.getFilters();
			showAffordablePlayersFilterApplied =
				filters[askingForIndex] === askingForFilter;
		}
	}

	const toggleShowAffordablePlayers = () => {
		if (dataTableHandle) {
			const enableFilters = dataTableHandle.getEnableFilters();

			// Start from either the current filters (if they are shown/enabled) or no filters at all
			const filters: string[] = enableFilters
				? [...dataTableHandle.getFilters()]
				: new Array(cols.length).fill("");

			// If we currently have this exact filter set, delete it. Otherwise, add it
			let newEnableFilters = true;
			if (filters[askingForIndex] === askingForFilter) {
				filters[askingForIndex] = "";

				// If no other filters are applied, hide filter bar
				if (filters.every((filter) => filter === "")) {
					newEnableFilters = false;
				}
			} else {
				filters[askingForIndex] = askingForFilter;
			}

			dataTableHandle.setFilters(filters, newEnableFilters);
		}
	};

	const playerInfoSeason =
		freeAgencySeason +
		(season === "current" && phase < PHASE.FREE_AGENCY ? 1 : 0);

	// "Hide refusals" filter: drop available free agents unwilling to sign with
	// you (signed/historical rows have no refusal concept and always show).
	const shownPlayers = hideRefusals
		? players.filter(
				(p) => p.freeAgentType !== "available" || p.mood?.user?.willing,
			)
		: players;

	// Recruiting: "Show suggested targets" in place of hiding refusals.
	const suggested =
		recruiting && onlySuggested
			? suggestedPids(
					recruiting,
					recruitRows.map((p) => p.recruit),
				)
			: undefined;
	const shownRecruits = suggested
		? recruitRows.filter((p) => suggested.has(p.pid))
		: recruitRows;

	const collegeRows: DataTableRow<"player">[] = shownRecruits.map((p) => {
		const r = p.recruit;
		const school = recruiting!.school;
		const cells: Record<string, DataTableRow["data"][number]> = {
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
			Ovr: { value: p.ratings.ovr, title: `${r.scouted}% scouted` },
			Pot: { value: p.ratings.pot, title: `${r.scouted}% scouted` },
			...Object.fromEntries(
				stats.map((stat) => [
					`stat:${stat}`,
					helpers.roundStat(p.stats[stat] ?? 0, stat),
				]),
			),
			Mood: school
				? wrappedMood({
						defaultType: "user",
						maxWidth: true,
						p,
						school: { abbrev: school.abbrev, ...RECRUIT_MOOD },
					})
				: null,
			"Asking For": wrappedCurrency(p.contract.amount, "M"),
			...collegeCells(r, recruiting!, school, gameSimInProgress, () =>
				setNegotiatePid(p.pid),
			),
		};
		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season: freeAgencySeason,
				playoffs: "regularSeason",
			},
			classNames: { "table-success": r.committedToYou },
			data: cols.map((col) => cells[col.key ?? col.title]),
		};
	});

	const rows: DataTableRow<"player">[] = shownPlayers.map((p) => {
		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season: playerInfoSeason,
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
					season: playerInfoSeason,
				}),
				p.ratings.pos,
				p.age,
				!challengeNoRatings ? p.ratings.ovr : null,
				!challengeNoRatings ? p.ratings.pot : null,
				p.prevTeam
					? wrappedTeamAbbrevLink({
							tid: p.prevTeam.tid,
							abbrev: p.prevTeam.abbrev,
							season: p.prevTeam.season,
						})
					: "None",
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
				p.freeAgentType === "available"
					? wrappedMood({
							defaultType: "user",
							maxWidth: true,
							p,
						})
					: undefined,
				wrappedContractAmount(p, p.contract.amount),
				wrappedContractExp(p),
				p.freeAgentType === "available"
					? spectator
						? null
						: faBoard
							? {
									value: board.includes(p.pid) ? (
										<button
											type="button"
											className="btn btn-sm btn-secondary"
											onClick={() =>
												updateBoard(board.filter((pid) => pid !== p.pid))
											}
										>
											#{board.indexOf(p.pid) + 1} ✕
										</button>
									) : (
										<button
											type="button"
											className="btn btn-sm btn-light-bordered"
											disabled={
												board.length >= faBoard.numSlots ||
												!p.mood.user.willing ||
												!canAffordBoard(p)
											}
											title={
												!p.mood.user.willing
													? "Refuses to sign with you"
													: !canAffordBoard(p)
														? "Can't afford"
														: undefined
											}
											onClick={() => updateBoard([...board, p.pid])}
										>
											Board
										</button>
									),
									searchValue: "Board",
									sortValue: "Board",
								}
							: {
									value: (
										<NegotiateButtons
											canGoOverCap={salaryCapType === "none"}
											capSpace={capSpace}
											disabled={gameSimInProgress}
											minContract={minContract}
											onNegotiate={async () => {
												await negotiationModal.negotiate(p.pid);
											}}
											spectator={spectator}
											p={p}
											willingToNegotiate={p.mood.user.willing}
										/>
									),
									classNames: "d-flex align-items-center gap-2",
									searchValue: p.mood.user.willing
										? "Negotiate Sign"
										: "Refuses!",
									sortValue: p.mood.user.willing
										? "Negotiate Sign"
										: "Refuses!",
								}
					: signedFreeAgentWrapped(
							p.freeAgentTransaction,
							freeAgencySeason,
							season,
							phase,
						),
			],
		};
	});

	const collegeSchool = recruiting?.school;
	const negotiateRow = recruiting
		? recruitRows.find((p) => p.pid === negotiatePid)?.recruit
		: undefined;
	const closeNegotiation = () => setNegotiatePid(undefined);
	const classEmpty =
		!!recruiting && !recruiting.portal && recruiting.classSize === 0;
	// Another school's: who it leads for, still deciding.
	const teamLeads = teamView
		? recruitRows.filter(
				(p) => p.recruit.place === 1 && p.recruit.committed === undefined,
			).length
		: 0;

	return (
		<>
			{recruiting?.teamPage && recruiting.team ? (
				// A school's page, reached from its team pages' links.
				<MoreLinks type="team" page="free_agents" tid={recruiting.team.tid} />
			) : recruiting ? (
				<MoreLinks type="recruiting" page="free_agents" />
			) : (
				<MoreLinks type="freeAgents" page="free_agents" />
			)}
			{recruiting && !collegeSchool ? (
				// Following a school, or another school's: where the class (or
				// portal) is, read only.
				<p>
					{recruiting.portal
						? `Round: ${Math.min(recruiting.portal.rounds, recruiting.portal.round + 1)} of ${recruiting.portal.rounds}.`
						: recruiting.week === undefined
							? null
							: recruiting.week >= recruiting.lastWeek
								? "Signing day is at the draft."
								: `Week: ${recruiting.week} of ${recruiting.lastWeek}.`}
					{teamView && !classEmpty ? (
						<>
							{recruiting.portal ? null : (
								<>
									{" "}
									Commits: <b>{teamView.commits}</b>
									{teamView.classRank !== undefined ? (
										<>
											{" "}
											(
											<a href={helpers.leagueUrl(["recruiting_classes"])}>
												#{teamView.classRank} class
											</a>
											)
										</>
									) : null}
									.
								</>
							)}{" "}
							Leads for: <b>{teamLeads}</b>.
						</>
					) : null}
				</p>
			) : season === "current" ? (
				<div className="d-flex gap-5">
					<div>
						<RosterSalarySummary
							capSpace={capSpace}
							college={
								collegeSchool
									? {
											adMove: collegeSchool.adMove,
											nilBudget: collegeSchool.nilBudget,
											spotsText: `open scholarship${numRosterSpots === 1 ? "" : "s"}`,
											nilHelp: recruiting?.portal
												? undefined
												: "Your NIL for this class, a share of your athletic director's yearly budget",
										}
									: undefined
							}
							numRosterSpots={numRosterSpots}
							payroll={payroll}
						/>

						{recruiting && collegeSchool ? (
							<p>
								{recruiting.portal ? (
									<>
										Round:{" "}
										<b>
											{Math.min(
												recruiting.portal.rounds,
												recruiting.portal.round + 1,
											)}
										</b>{" "}
										of {recruiting.portal.rounds}.{" "}
									</>
								) : recruiting.week === undefined ? null : recruiting.week >=
								  recruiting.lastWeek ? (
									<>Signing day is at the draft. </>
								) : (
									<>
										Week: <b>{recruiting.week}</b> of {recruiting.lastWeek}
										.{" "}
									</>
								)}
								{recruiting.portal ? null : (
									<>
										Commits: <b>{collegeSchool.commits}</b>
										{collegeSchool.classRank !== undefined ? (
											<>
												{" "}
												(
												<a href={helpers.leagueUrl(["recruiting_classes"])}>
													#{collegeSchool.classRank} class
												</a>
												)
											</>
										) : null}
										.{" "}
									</>
								)}
								Official visits: <b>{collegeSchool.visitsUsed}</b> of{" "}
								{collegeSchool.visitsMax}.{" "}
								<HelpPopover title="Recruiting">
									Your list is where your recruiting goes each week, split by
									priority: the higher, the faster he warms to you and the
									sharper your scouting of him.{" "}
									{recruiting.portal
										? "The portal closes at the preseason."
										: "Commits sign on signing day, at the draft."}
								</HelpPopover>
							</p>
						) : (
							<SalaryCapInfo className="mb-3" />
						)}

						{showShowPlayersAffordButton && !classEmpty ? (
							<button
								className="btn btn-secondary mb-3 me-2"
								onClick={toggleShowAffordablePlayers}
							>
								{showAffordablePlayersFilterApplied
									? "Show players with any asking price"
									: "Show players you can afford now"}
							</button>
						) : null}
						{recruiting && collegeSchool ? (
							<>
								{classEmpty ? null : (
									<button
										className="btn btn-secondary mb-3 me-3"
										disabled={recruiting.week === undefined}
										onClick={() => setOnlySuggested((prev) => !prev)}
									>
										{onlySuggested
											? "Show all players"
											: "Show suggested targets"}
									</button>
								)}
								<div className="form-check form-switch d-inline-block mb-3">
									<input
										className="form-check-input"
										type="checkbox"
										id="auto-recruit"
										checked={collegeSchool.auto}
										onChange={(event) =>
											void recruitAct({
												type: "auto",
												auto: event.target.checked,
											})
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
							</>
						) : (
							<button
								className="btn btn-secondary mb-3"
								onClick={() => setHideRefusals((prev) => !prev)}
							>
								{hideRefusals
									? "Show players who refuse to sign"
									: "Hide players who refuse to sign"}
							</button>
						)}
					</div>
				</div>
			) : null}

			{recruiting && collegeSchool ? (
				<RecruitingListPanel
					recruiting={recruiting}
					rows={recruitRows.map((p) => p.recruit)}
					disabled={gameSimInProgress}
					onNegotiate={setNegotiatePid}
				/>
			) : null}

			{faBoard ? (
				<FaBoardPanel
					board={board}
					faBoard={faBoard}
					players={players}
					canAfford={canAffordBoard}
					readOnly={spectator}
					onMove={(pid, dir) => {
						const i = board.indexOf(pid);
						const j = i + dir;
						if (i === -1 || j < 0 || j >= board.length) {
							return;
						}
						const next = [...board];
						[next[i], next[j]] = [next[j]!, next[i]!];
						updateBoard(next);
					}}
					onRemove={(pid) => {
						updateBoard(board.filter((pid2) => pid2 !== pid));
					}}
				/>
			) : null}

			{gameSimInProgress && (collegeSchool || (!recruiting && !spectator)) ? (
				<p className="text-danger">
					{recruiting
						? "Stop game simulation to make offers."
						: "Stop game simulation to sign free agents."}
				</p>
			) : null}

			{recruiting || mpOnlyWatches ? null : spectator ? (
				<div>
					<div className="alert alert-danger d-inline-block">
						The AI will handle signing free agents in spectator mode.
					</div>
				</div>
			) : challengeNoFreeAgents ? (
				<div>
					<div className="alert alert-danger d-inline-block">
						<b>Challenge Mode:</b> You are not allowed to sign free agents,
						except to minimum contracts.
					</div>
				</div>
			) : null}

			{classEmpty ? (
				<p>The class arrives when the regular season starts.</p>
			) : (
				<DataTable
					cols={cols}
					defaultSort={
						teamView
							? // Its commits, then where it leads.
								[colKeys.indexOf("Standing"), "asc"]
							: [
									recruiting
										? colKeys.indexOf(recruiting.portal ? "Ovr" : "Stars")
										: colKeys.indexOf(askingForText),
									"desc",
								]
					}
					defaultStickyCols={window.mobile ? 0 : 1}
					name={
						recruiting
							? `${recruiting.portal ? "TransferPortalPlayers" : "RecruitingClass"}${teamView ? "School" : ""}`
							: "FreeAgents"
					}
					pagination
					ref={setDataTableHandle}
					rows={recruiting ? collegeRows : rows}
				/>
			)}

			{recruiting ? (
				<NegotiationModal
					close={closeNegotiation}
					college={
						negotiateRow
							? recruitDeal(negotiateRow, recruiting, closeNegotiation)
							: undefined
					}
					negotiationProps={undefined}
					show={negotiateRow !== undefined}
				/>
			) : (
				<NegotiationModal {...negotiationModal.props} />
			)}
		</>
	);
};

export default FreeAgents;
