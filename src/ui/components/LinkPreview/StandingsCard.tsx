import clsx from "clsx";
import { brandVars } from "../TeamBanner.tsx";
import { useLocal } from "../../util/local.ts";
import { getColAlignClass } from "../../util/getColAlignClass.ts";
import { getStandingsCols, TeamColumn } from "../../views/Standings.tsx";
import type { LinkPreviewStandingsCard } from "../../../common/linkPreview.ts";

// A SEASON'S STANDINGS AT A GLANCE (a link's quick look, see LinkPreview):
// each conference's table side by side as the Standings page has it - its
// places, the lines for the playoffs and play-in, W L % GB (its first
// columns).

const COLS = 4;

export const StandingsCard = ({ s }: { s: LinkPreviewStandingsCard }) => {
	const { userTid } = useLocal(["userTid"]);
	const { page } = s;
	const cols = getStandingsCols(page).slice(0, COLS);
	const byConf = page.playoffsByConf !== false;
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(undefined)}>
				<div className="lp-band-words">
					<div className="lp-kicker">{s.season}</div>
					<div className="lp-title">Standings</div>
				</div>
			</div>
			<div className="lp-player-body lp-page">
				<div className="row">
					{s.groups.map((group) => {
						const rank = (t: (typeof group.teams)[number]) =>
							byConf ? t.rank.conf : t.rank.league;
						const maxRank = Math.max(...group.teams.map(rank));
						return (
							<div key={group.name}>
								<table className="table table-sm table-borderless mb-0 lp-table lp-standings">
									<thead>
										<tr>
											<th>{group.name}</th>
											{cols.map(({ col }) => (
												<th
													key={col.title}
													className={getColAlignClass(col)}
													title={col.desc}
												>
													{col.title}
												</th>
											))}
										</tr>
									</thead>
									<tbody>
										{group.teams.map((t, i) => (
											<tr
												key={t.tid}
												className={clsx({
													"table-info": t.tid === userTid,
													separator:
														i === page.maxPlayoffSeed - 1 ||
														i === page.maxPlayoffSeedNoPlayIn - 1,
												})}
											>
												<TeamColumn
													maxRank={maxRank}
													noLinks
													rank={rank(t)}
													season={s.season}
													t={t}
												/>
												{cols.map(({ col, value }) => (
													<td key={col.title} className={getColAlignClass(col)}>
														{value(t)}
													</td>
												))}
											</tr>
										))}
									</tbody>
								</table>
							</div>
						);
					})}
				</div>
			</div>
		</>
	);
};
