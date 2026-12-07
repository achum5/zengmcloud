import { useState } from "react";
import clsx from "clsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import { showNotification } from "../util/showNotification.ts";
import { fmtNil } from "./CollegeNil.tsx";
import { Mood } from "./Mood.tsx";
import type {
	RecruitPriority,
	RecruitPromise,
} from "../../common/collegeTypes.ts";
import type { View } from "../../common/types.ts";
import type { SchoolRecruitAction } from "../../worker/core/collegeLevel/recruiting.ts";

// Everything about one recruit (or portal player) as the school you coach
// sees him: where you stand, the schools after him, and every move you can
// make. Drawn in the Recruiting page's Negotiate window and on his player
// page.

export type RecruitingProps = Extract<
	View<"recruiting">,
	{ collegeLevel: true }
>;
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

export const PROMISE_LABELS: Record<RecruitPromise, string> = {
	starter: "Start as a freshman",
	minutes: "20+ minutes",
};

const rosterUrl = (x: { abbrev: string; tid: number }) =>
	helpers.leagueUrl(["roster", `${x.abbrev}_${x.tid}`]);

// "2nd of 6, DUR leads", "1st of 5", "Committed".
export const Standing = ({ r }: { r: RecruitRow }) => {
	const leader = r.schools[0];
	if (r.committedToYou) {
		return <span className="text-success fw-bold">Committed</span>;
	}
	if (r.committed) {
		return (
			<span className="text-nowrap">
				Committed to <a href={rosterUrl(r.committed)}>{r.committed.abbrev}</a>
			</span>
		);
	}
	if (r.place === undefined) {
		return null;
	}
	return (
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
}: {
	recruit: RecruitRow;
	school: RecruitSchool;
	portal: RecruitingProps["portal"];
	week: number | undefined;
	maxTargets: number;
	listCount: number;
	onPull?: () => void;
	// His mood about your school (the Negotiate window has it up top).
	showMood?: boolean;
}) => {
	const [promise, setPromise] = useState<RecruitPromise | "">(
		recruit.promise ?? "",
	);
	const nilLeft = school.nilBudget - school.nilPledged;
	const room = nilLeft + (recruit.offer ?? 0);
	const over = week === undefined;
	const onList = recruit.priority !== undefined;
	const roundOf = (wk: number) =>
		portal ? `round ${Math.ceil(wk / portal.weeksPerRound)}` : `week ${wk}`;

	return (
		<>
			<div className="mb-3">
				{showMood && recruit.mood ? (
					<div className="d-flex align-items-center gap-2 mb-1">
						Mood:{" "}
						<Mood
							defaultType="user"
							p={recruit}
							school={{ abbrev: school.abbrev }}
						/>
					</div>
				) : null}
				{recruit.place !== undefined || recruit.committed ? (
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
				<div>
					NIL left: {fmtNil(nilLeft)} of {fmtNil(school.nilBudget)}
				</div>
				{recruit.offer === undefined && recruit.place === 1 && !over ? (
					<div className="text-danger">
						He won't commit to you without an offer.
					</div>
				) : null}
			</div>

			{over ? null : (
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

			{onList ? (
				<>
					<div className="d-flex flex-wrap gap-2 mb-3">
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
									{portal && key === "starter"
										? "Starter"
										: PROMISE_LABELS[key]}
								</option>
							))}
						</select>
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
					</div>
					<div className="list-group mb-3" style={{ maxWidth: 575 }}>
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
											void recruitAct({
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
								<td className="text-end">{x.pct < 1 ? "<1" : x.pct}%</td>
								<td>{x.visit ? "Yes" : null}</td>
							</tr>
						))}
					</tbody>
				</table>
			) : null}
		</>
	);
};
