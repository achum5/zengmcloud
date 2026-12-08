import { Fragment } from "react";
import { helpers } from "../../util/helpers.ts";
import { fmtNil, Stars } from "../../components/CollegeNil.tsx";
import type { View } from "../../../common/types.ts";
import type { RecruitMove } from "../../../common/collegeTypes.ts";

type Row = NonNullable<View<"player">["recruitments"]>[number];

const MOVE_TEXT: Record<RecruitMove["type"], string> = {
	offer: "Offered",
	pull: "Pulled offer",
	visit: "Visit",
	commit: "Committed",
	decommit: "Decommitted",
	drop: "Dropped him",
};

const rosterUrl = (x: { abbrev: string; tid: number }, season: number) =>
	helpers.leagueUrl(["roster", `${x.abbrev}_${x.tid}`, season]);

// His recruitments that are over (p.recruitments), one block each, oldest
// first: out of high school or out of the portal, where he ranked, the
// schools after him as it ended with their offers, visits and moves, and
// where he signed.
export const Recruitments = ({ rows }: { rows: Row[] }) => (
	<>
		{rows.map((row, i) => {
			const when = (week: number) =>
				row.weeksPerRound
					? `rd ${Math.ceil(week / row.weeksPerRound)}`
					: week <= 0
						? "early"
						: `wk ${week}`;
			return (
				<div key={i} className="mb-3">
					<div className="mb-1">
						<b>{row.season}</b>{" "}
						{row.from ? (
							<>
								Transfer portal from{" "}
								<a href={rosterUrl(row.from, row.season)}>
									{row.from.region || row.from.abbrev}
								</a>
								{row.from.released || row.from.why.length > 0 ? (
									<span className="text-body-secondary">
										{" "}
										(
										{[
											...(row.from.released ? ["Released"] : []),
											...row.from.why,
										].join(", ")}
										)
									</span>
								) : null}
							</>
						) : (
							"High school"
						)}
						{row.rank !== undefined ? <> · #{row.rank}</> : null}
						{row.stars !== undefined ? (
							<>
								{" "}
								· <Stars stars={row.stars} />
							</>
						) : null}
						{row.ask !== undefined ? <> · Asked {fmtNil(row.ask)}</> : null}
					</div>
					<div className="mb-1">
						{row.signed ? (
							<>
								Signed with{" "}
								<a href={rosterUrl(row.signed, row.season + 1)}>
									{row.signed.region || row.signed.abbrev}
								</a>
								{row.signed.nil !== undefined
									? `, ${fmtNil(row.signed.nil)}`
									: null}
								{row.signed.late ? " (after the portal closed)" : null}
							</>
						) : (
							"Didn't sign"
						)}
					</div>
					{row.schools.length > 0 ? (
						<div className="table-responsive">
							<table className="table table-sm table-striped table-nonfluid mb-0">
								<thead>
									<tr>
										<th>#</th>
										<th>School</th>
										<th className="text-end">Offer</th>
										<th>Visit</th>
										<th>Moves</th>
									</tr>
								</thead>
								<tbody>
									{row.schools.map((x, j) => (
										<tr
											key={x.tid}
											className={
												row.signed?.tid === x.tid ? "fw-bold" : undefined
											}
										>
											<td>{j + 1}</td>
											<td className="text-nowrap">
												<a href={rosterUrl(x, row.season)}>
													{x.region || x.abbrev}
												</a>
											</td>
											<td className="text-end">
												{x.offer !== undefined ? fmtNil(x.offer) : null}
											</td>
											<td>{x.visit ? "Yes" : null}</td>
											<td>
												{x.moves.map((move, k) => (
													<Fragment key={k}>
														{k > 0 ? ", " : null}
														<span className="text-nowrap">
															{MOVE_TEXT[move.type]}
															{move.type === "offer" && move.nil !== undefined
																? ` ${fmtNil(move.nil)}`
																: null}{" "}
															{when(move.week)}
														</span>
													</Fragment>
												))}
											</td>
										</tr>
									))}
								</tbody>
							</table>
						</div>
					) : null}
				</div>
			);
		})}
	</>
);
