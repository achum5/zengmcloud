import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import { PLAYER } from "../../../common/constants.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import Overall from "../../views/TeamHistory/Overall.tsx";
import Seasons from "../../views/TeamHistory/Seasons.tsx";
import type { LinkPreviewFranchiseCard } from "../../../common/linkPreview.ts";

// A FRANCHISE AT A GLANCE (a link's quick look, see LinkPreview): its band
// with its record all time and its titles, then the top of its Team History
// page - Overall and its latest Seasons side by side, then the first rows of
// its Players table.

// (On a phone the table keeps to the screen: minutes and PER go.)
const phoneHides = (key: string | undefined) =>
	key === "stat:min" || key === "stat:per" ? "lp-phone-hide" : undefined;

export const FranchiseCard = ({ f }: { f: LinkPreviewFranchiseCard }) => {
	const { team, page } = f;
	const cols = getCols(
		[
			"Name",
			"Pos",
			...page.stats.map((stat) => `stat:${stat}`),
			"Titles",
			"Last Season",
		],
		{ Titles: { titleReact: <span className="ring" /> } },
	);
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(team.colors)}>
				<TeamLogoInline
					imgURL={team.imgURL}
					imgURLSmall={team.imgURLSmall}
					includePlaceholderIfNoLogo
					on={bannerColors(team.colors).bg}
					size={44}
				/>
				<div className="lp-band-words">
					<div className="lp-kicker">{team.region} · all time</div>
					<div className="lp-title">{team.name}</div>
					<div className="lp-band-sub">
						{helpers.formatRecord({
							won: page.totalWon,
							lost: page.totalLost,
							otl: page.totalOtl,
							tied: page.totalTied,
						})}{" "}
						({helpers.roundWinp(page.totalWinp)})
					</div>
				</div>
				<div className="lp-band-ovr">
					{page.school ? "National Titles" : "Championships"}:{" "}
					{page.championships}
				</div>
			</div>
			<div className="lp-player-body lp-page">
				<div className="row">
					<div>
						<h2>Overall</h2>
						<Overall
							bestRecord={page.bestRecord}
							championships={page.championships}
							finalsAppearances={page.finalsAppearances}
							noLinks
							numSeasons={page.numSeasons}
							playoffAppearances={page.playoffAppearances}
							school={page.school}
							totalLost={page.totalLost}
							totalOtl={page.totalOtl}
							totalTied={page.totalTied}
							totalWinp={page.totalWinp}
							totalWon={page.totalWon}
							worstRecord={page.worstRecord}
						/>
					</div>
					<div>
						<h2>Seasons</h2>
						<Seasons history={page.history} noLinks userSeasons={[]} />
					</div>
				</div>
				{page.players.length > 0 ? (
					<table className="table table-sm table-borderless mb-0 lp-table">
						<thead>
							<tr>
								{cols.map((col, i) => (
									<th key={i} className={phoneHides(col.key)} title={col.desc}>
										{col.titleReact ?? col.title}
									</th>
								))}
							</tr>
						</thead>
						<tbody>
							{page.players.map((p) => (
								<tr
									key={p.pid}
									className={
										// (The page's: red Hall of Famers, green on the team now,
										// blue elsewhere.)
										p.hof
											? "table-danger"
											: p.tid === page.tid
												? "table-success"
												: p.tid > PLAYER.RETIRED
													? "table-info"
													: undefined
									}
								>
									<td>
										<PlayerNameLabels
											pid={p.pid}
											firstName={p.firstName}
											firstNameShort={p.firstNameShort}
											lastName={p.lastName}
											disableNameLink
											hideRatingsPopover
										/>
									</td>
									<td>{p.pos}</td>
									{page.stats.map((stat) => (
										<td key={stat} className={phoneHides(`stat:${stat}`)}>
											{helpers.roundStat(p.careerStats[stat], stat)}
										</td>
									))}
									<td>{p.numRings}</td>
									<td>{p.lastYr}</td>
								</tr>
							))}
						</tbody>
					</table>
				) : null}
			</div>
		</>
	);
};
