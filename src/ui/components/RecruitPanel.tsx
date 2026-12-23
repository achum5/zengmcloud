import clsx from "clsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { fmtNil } from "./CollegeNil.tsx";
import { Mood } from "./Mood.tsx";
import type { RecruitPriority } from "../../common/collegeTypes.ts";
import type { SchoolRecruitAction } from "../../worker/core/collegeLevel/recruiting.ts";
import type { RecruitingBoard } from "../../worker/core/collegeLevel/recruitingBoard.ts";

// Everything about one recruit (or portal player) as the school you coach
// sees him: where you stand, the schools after him, and every move you can
// make. Drawn in the negotiation window on Recruiting (the Free Agents
// page's college page) and on his player page.

export type RecruitingProps = RecruitingBoard;
export type RecruitRow = RecruitingProps["recruits"][number];
export type RecruitSchool = NonNullable<RecruitingProps["school"]>;

export const recruitAct = async (action: SchoolRecruitAction) => {
	const result = await toWorker("main", "collegeSchoolRecruitAction", action);
	if (result.error) {
		showNotification({ type: "error", text: result.error });
	}
	return !result.error;
};

export const PRIORITY_LABELS: Record<RecruitPriority, string> = {
	3: "High",
	2: "Medium",
	1: "Low",
};

const rosterUrl = (x: { abbrev: string; tid: number }) =>
	helpers.leagueUrl(["roster", `${x.abbrev}_${x.tid}`]);

// "2nd of 6, DUR leads", "1st of 5", "Committed".
// (split: the school in the lead under your place, for a narrow column.)
export const Standing = ({ r, split }: { r: RecruitRow; split?: boolean }) => {
	const leader = r.schools[0];
	if (r.committedToYou) {
		return <span className="text-success fw-bold">Committed</span>;
	}
	if (r.committed) {
		return (
			<span className={split ? undefined : "text-nowrap"}>
				Committed to <a href={rosterUrl(r.committed)}>{r.committed.abbrev}</a>
			</span>
		);
	}
	if (r.place === undefined) {
		// Following, with no school: who leads.
		return leader ? (
			<span className="text-nowrap" title={`${leader.pct}% to pick them`}>
				<a href={rosterUrl(leader)}>{leader.abbrev}</a> leads
			</span>
		) : null;
	}
	return (
		<span
			className={clsx("text-nowrap", { "text-success": r.place === 1 })}
			title={
				// (His mood is about your school: your own board.)
				r.place === 1 && r.offer === undefined && r.mood !== undefined
					? "He won't commit to you without an offer"
					: undefined
			}
		>
			{helpers.ordinal(r.place)} of {r.suitors}
			{!split && r.place > 1 && leader ? (
				<>
					, <a href={rosterUrl(leader)}>{leader.abbrev}</a> leads
				</>
			) : null}
		</span>
	);
};

export const RecruitPanel = ({
	recruit,
	school,
	portal,
	week,
	maxTargets,
	listCount,
	onPull,
	showMood,
	hideOffers,
}: {
	recruit: RecruitRow;
	// The school you coach (none when following).
	school: RecruitSchool | undefined;
	portal: RecruitingProps["portal"];
	week: number | undefined;
	maxTargets: number;
	listCount: number;
	onPull?: () => void;
	// His mood about your school (the Negotiate window has it up top).
	showMood?: boolean;
	// The negotiation window lists the offers itself, as a pro's contracts.
	hideOffers?: boolean;
}) => {
	const nilLeft = school ? school.nilBudget - school.nilPledged : 0;
	const room = nilLeft + (recruit.offer ?? 0);
	const over = week === undefined;
	const onList = !!school && recruit.priority !== undefined;
	const roundOf = (wk: number) =>
		portal ? `round ${Math.ceil(wk / portal.weeksPerRound)}` : `week ${wk}`;

	return (
		<>
			<div className="mb-3">
				{showMood && school && recruit.mood ? (
					<div className="d-flex align-items-center gap-2 mb-1">
						Mood:{" "}
						<Mood
							defaultType="user"
							p={recruit}
							school={{ abbrev: school.abbrev }}
						/>
					</div>
				) : null}
				{recruit.place !== undefined ||
				recruit.committed ||
				recruit.schools.length > 0 ? (
					<div>
						Standing: <Standing r={recruit} />
					</div>
				) : null}
				{recruit.wants.length > 0 ? (
					<div>Wants: {recruit.wants.join(", ")}</div>
				) : null}
				{!over && recruit.committed === undefined ? (
					<div>
						Ready to commit:{" "}
						{recruit.ready <= week ? "now" : roundOf(recruit.ready)}
					</div>
				) : null}
				{recruit.draft ? (
					<div>
						Projected draft: {recruit.draft.year} ({recruit.draft.text})
					</div>
				) : null}
				{school ? (
					<div>
						NIL left: {fmtNil(nilLeft)} of {fmtNil(school.nilBudget)}
					</div>
				) : null}
				{recruit.offer === undefined && recruit.place === 1 && !over ? (
					<div className="text-danger">
						He won't commit to you without an offer.
					</div>
				) : null}
			</div>

			{over || !school ? null : (
				<div className="d-flex flex-wrap gap-2 mb-3">
					{onList ? (
						<>
							<select
								className="form-select w-auto"
								aria-label="Priority"
								title="How much of your weekly recruiting and scouting goes to him"
								value={recruit.priority}
								onChange={(event) =>
									void recruitAct({
										type: "priority",
										pid: recruit.pid,
										priority: Number(event.target.value) as RecruitPriority,
									})
								}
							>
								{([3, 2, 1] as const).map((x) => (
									<option key={x} value={x}>
										{PRIORITY_LABELS[x]} priority
									</option>
								))}
							</select>
							<button
								type="button"
								className="btn btn-light-bordered"
								onClick={() =>
									void recruitAct({ type: "remove", pid: recruit.pid })
								}
							>
								Take off your list
							</button>
							{recruit.visitWeek !== undefined ? (
								<span className="align-self-center">
									Official visit:{" "}
									{week !== undefined && recruit.visitWeek <= week
										? "done"
										: roundOf(recruit.visitWeek)}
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
									onClick={() =>
										void recruitAct({ type: "visit", pid: recruit.pid })
									}
								>
									Official visit ({school.visitsMax - school.visitsUsed} left)
								</button>
							)}
						</>
					) : (
						<button
							type="button"
							className="btn btn-primary"
							disabled={listCount >= maxTargets}
							title={
								listCount >= maxTargets
									? `Your list is full (${maxTargets})`
									: undefined
							}
							onClick={() => void recruitAct({ type: "add", pid: recruit.pid })}
						>
							Recruit
						</button>
					)}
				</div>
			)}

			{onList && school ? (
				<>
					<div
						className={clsx("list-group mb-3", { "d-none": hideOffers })}
						style={{ maxWidth: 575 }}
					>
						{recruit.offerOdds.map(({ nil, pct }) => {
							const current = recruit.offer === nil;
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
											void recruitAct({
												type: "offer",
												pid: recruit.pid,
												nil,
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
							className="btn btn-danger mb-3"
							onClick={async () => {
								if (await recruitAct({ type: "pull", pid: recruit.pid })) {
									onPull?.();
								}
							}}
						>
							Pull offer
						</button>
					) : null}
				</>
			) : null}

			{recruit.schools.length > 0 ? (
				<table className="table table-sm table-striped table-nonfluid mb-0">
					<thead>
						<tr>
							<th>#</th>
							<th>School</th>
							<th className="text-end" title="Odds he picks each school">
								Odds
							</th>
							<th title="Had him on an official visit">Visit</th>
						</tr>
					</thead>
					<tbody>
						{recruit.schools.map((x, i) => (
							<tr key={x.tid} className={clsx({ "fw-bold": x.you })}>
								<td>{i + 1}</td>
								<td>
									<a href={rosterUrl(x)}>{x.name || x.abbrev}</a>
									{recruit.committed?.tid === x.tid ? " (committed)" : null}
								</td>
								<td
									className="text-end"
									title={x.full ? "No scholarship left" : undefined}
								>
									{x.full ? 0 : x.pct < 1 ? "<1" : x.pct}%
								</td>
								<td>{x.visit ? "Yes" : null}</td>
							</tr>
						))}
					</tbody>
				</table>
			) : null}
		</>
	);
};
