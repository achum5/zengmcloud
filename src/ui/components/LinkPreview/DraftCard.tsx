import { brandVars } from "../TeamBanner.tsx";
import { Face } from "./parts.tsx";
import { useLocal } from "../../util/local.ts";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import { PLAYER } from "../../../common/constants.ts";
import { orderBy } from "../../../common/utils.ts";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import { DraftSummary } from "../../views/DraftHistory.tsx";
import type { LinkPreviewDraftCard } from "../../../common/linkPreview.ts";

// A DRAFT CLASS AT A GLANCE (a link's quick look, see LinkPreview): the first
// pick on his team's colors, then the top of its Draft History - the page's
// summary, and its first picks in the page's columns (at draft, now, career).

const PICKS = 10;

// (On a phone the table keeps to the screen: minutes and PER go.)
const phoneHides = (key: string) =>
	key === "stat:min" || key === "stat:per" ? "lp-phone-hide" : undefined;

export const DraftCard = ({ d }: { d: LinkPreviewDraftCard }) => {
	const { first } = d;
	const { challengeNoRatings, userTid } = useLocal([
		"challengeNoRatings",
		"userTid",
	]);
	const picks = orderBy(
		d.players.filter((p) => p.draft.round >= 1),
		[(p) => p.draft.round, (p) => p.draft.pick],
	).slice(0, PICKS);
	const statKeys = d.stats.map((stat) => `stat:${stat}`);
	const cols = getCols(["Ovr", "Pot", ...statKeys]);

	return (
		<>
			<div
				className="lp-band lp-band-1 lp-band-player"
				style={brandVars(first?.team?.colors)}
			>
				{first?.pid !== undefined ? (
					<Face pid={first.pid} season={d.season} className="lp-big-face" />
				) : null}
				<div className="lp-band-words">
					<div className="lp-kicker">
						{d.season} draft{first ? ` · ${first.label}` : ""}
					</div>
					<div className="lp-title">{first?.name ?? "Draft"}</div>
					<div className="lp-band-sub">
						{[first?.sub, `${d.numPicks} picks`].filter(Boolean).join(" · ")}
					</div>
				</div>
			</div>
			<div className="lp-player-body lp-page">
				<DraftSummary
					linked={false}
					players={d.players}
					summaryStat={d.summaryStat}
				/>
				{picks.length > 0 ? (
					<table className="table table-sm table-borderless mb-0 lp-table">
						<thead>
							<tr className="lp-table-super">
								<th colSpan={3} />
								<th colSpan={2}>At Draft</th>
								<th colSpan={2}>Current</th>
								<th colSpan={statKeys.length}>Career Stats</th>
							</tr>
							<tr>
								<th>Pick</th>
								<th>Name</th>
								<th>Team</th>
								{[cols[0]!, cols[1]!, ...cols].map((col, i) => (
									<th
										key={i}
										className={phoneHides(col.key ?? "")}
										title={col.desc}
									>
										{col.title}
									</th>
								))}
							</tr>
						</thead>
						<tbody>
							{picks.map((p) => {
								const showRatings =
									!challengeNoRatings || p.currentTid === PLAYER.RETIRED;
								return (
									<tr
										key={p.pid}
										className={
											p.draft.tid === userTid ? "table-info" : undefined
										}
									>
										<td>
											{p.draft.round}-{p.draft.pick}
										</td>
										<td>
											<PlayerNameLabels
												pid={p.pid}
												pos={p.pos}
												season={d.season}
												firstName={p.firstName}
												firstNameShort={p.firstNameShort}
												lastName={p.lastName}
												disableNameLink
												hideRatingsPopover
											/>
										</td>
										<td>{d.teamsByTid[p.draft.tid]?.abbrev}</td>
										<td>{showRatings ? p.draft.ovr : null}</td>
										<td>{showRatings ? p.draft.pot : null}</td>
										<td>{showRatings ? p.currentOvr : null}</td>
										<td>{showRatings ? p.currentPot : null}</td>
										{d.stats.map((stat) => (
											<td key={stat} className={phoneHides(`stat:${stat}`)}>
												{helpers.roundStat(p.careerStats[stat], stat)}
											</td>
										))}
									</tr>
								);
							})}
						</tbody>
					</table>
				) : null}
			</div>
		</>
	);
};
