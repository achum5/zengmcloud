import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { getCols } from "../../../common/getCols.ts";
import { PLAYER } from "../../../common/constants.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import { RatingWithChange } from "../RatingWithChange.tsx";
import { PlusMinus } from "../PlusMinus.tsx";
import { Contract } from "../contract.tsx";
import { TeamRating } from "../../views/Roster/TopStuff.tsx";
import { StartingFive } from "./StartingFive.tsx";
import type { LinkPreviewTeamCard } from "../../../common/linkPreview.ts";

// A TEAM AT A GLANCE (a link's quick look, see LinkPreview): the top of its
// page, compact. Its record and place on its colors with its team rating and
// MOV, the page's other numbers on a line, its starting five (this season's)
// 1 to 5, then the rest of its roster table as the page has it (a size down,
// without the page's buttons).

// (On a phone the table keeps to the screen: age, games and minutes go.)
const phoneHides = (key: string | undefined) =>
	key === "Age" || key === "stat:gp" || key === "stat:min"
		? "lp-phone-hide"
		: undefined;

export const TeamCard = ({ t }: { t: LinkPreviewTeamCard }) => {
	const { challengeNoRatings, season: currentSeason } = useLocal([
		"challengeNoRatings",
		"season",
	]);

	// (A school's with its conference record: "18-4, 9-2 Conf".)
	const record = helpers.formatTeamRecord(t);
	const place =
		t.place !== undefined && t.won + t.lost + (t.tied ?? 0) + (t.otl ?? 0) > 0
			? `${helpers.ordinal(t.place)} in ${t.conf}`
			: undefined;

	// As the page's: a school's NIL this season only, its class.
	const showContract = t.season === currentSeason || !t.school;
	const cols = getCols(
		[
			"Name",
			"Pos",
			"Age",
			"Ovr",
			"Pot",
			...(showContract ? ["Contract"] : []),
			...t.stats.map((stat) => `stat:${stat}`),
		],
		t.school
			? { Contract: { title: "NIL", desc: "NIL deal this season" } }
			: {},
	);

	// (This season's five, as the roster has them; a past season's roster is
	// only its table.)
	const numStarters =
		t.season === currentSeason && t.players.length > t.numPlayersOnCourt
			? t.numPlayersOnCourt
			: 0;
	const starters = t.players.slice(0, numStarters);
	const rest = t.players.slice(numStarters);

	const ranked = (label: string, x: LinkPreviewTeamCard["pts"]) =>
		x ? (
			<span className="text-nowrap">
				<b>{label}</b>: {helpers.roundStat(x.value, "pts")}
				{x.rank !== undefined && t.numTeams !== undefined ? (
					<span className="text-body-secondary">
						{" "}
						({helpers.ordinal(x.rank)} of {t.numTeams})
					</span>
				) : null}
			</span>
		) : null;

	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(t.colors)}>
				<TeamLogoInline
					imgURL={t.imgURL}
					imgURLSmall={t.imgURLSmall}
					includePlaceholderIfNoLogo
					on={bannerColors(t.colors).bg}
					size={44}
				/>
				<div className="lp-band-words">
					<div className="lp-kicker">
						{t.region} · {t.season}
					</div>
					<div className="lp-title">
						<RankTag rank={t.rank} />
						{t.name}
					</div>
					<div className="lp-band-sub">
						{[record, place, t.roundsWonText].filter(Boolean).join(" · ")}
					</div>
				</div>
				{t.ovr !== undefined || t.mov !== undefined ? (
					<div className="lp-band-ovr">
						{t.ovr !== undefined && t.ovrCurrent !== undefined ? (
							<div>
								Team rating:{" "}
								<TeamRating ovr={t.ovr} ovrCurrent={t.ovrCurrent} plain />
							</div>
						) : null}
						{t.mov !== undefined ? (
							<div>
								MOV: <PlusMinus>{t.mov}</PlusMinus>
							</div>
						) : null}
					</div>
				) : null}
			</div>
			<div className="lp-player-body lp-team-body">
				<div className="lp-team-info">
					{ranked("PTS/G", t.pts)}
					{ranked("Opp PTS/G", t.oppPts)}
					{t.avgAge !== undefined ? (
						<span className="text-nowrap">
							<b>Age</b>: {t.avgAge.toFixed(1)}
						</span>
					) : null}
					{t.payroll !== undefined ? (
						<span className="text-nowrap">
							<b>{t.school ? "NIL payroll" : "Payroll"}</b>:{" "}
							{helpers.formatCurrency(t.payroll / 1000, "M")}
						</span>
					) : null}
				</div>
				{starters.length > 0 ? (
					<StartingFive
						players={starters}
						season={t.season}
						showRatings={!challengeNoRatings}
					/>
				) : null}
				{rest.length > 0 ? (
					<table className="table table-sm table-borderless mb-0 lp-table">
						<thead>
							<tr>
								{cols.map((col, i) => (
									<th key={i} className={phoneHides(col.key)} title={col.desc}>
										{col.title}
									</th>
								))}
							</tr>
						</thead>
						<tbody>
							{rest.map((p) => {
								const showRatings =
									!challengeNoRatings || p.tid === PLAYER.RETIRED;
								return (
									<tr key={p.pid}>
										<td>
											<PlayerNameLabels
												pid={p.pid}
												injury={p.injury}
												season={t.season}
												firstName={p.firstName}
												firstNameShort={p.firstNameShort}
												lastName={p.lastName}
												neverShowCountry
												disableNameLink
												hideRatingsPopover
											/>
										</td>
										<td>{p.ratings.pos}</td>
										<td className={phoneHides("Age")}>{p.age}</td>
										<td>
											{showRatings ? (
												<RatingWithChange change={p.ratings.dovr}>
													{p.ratings.ovr}
												</RatingWithChange>
											) : null}
										</td>
										<td>
											{showRatings ? (
												<RatingWithChange change={p.ratings.dpot}>
													{p.ratings.pot}
												</RatingWithChange>
											) : null}
										</td>
										{showContract ? (
											<td>
												{t.school ? (
													p.nil === undefined ? null : (
														helpers.formatCurrency(p.nil / 1000, "M")
													)
												) : p.contract.amount > 0 ? (
													<Contract fixedDecimals p={p} season={t.season} />
												) : null}
											</td>
										) : null}
										{t.stats.map((stat) => (
											<td key={stat} className={phoneHides(`stat:${stat}`)}>
												{helpers.roundStat((p.stats as any)[stat], stat)}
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
