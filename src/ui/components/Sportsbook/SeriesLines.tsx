import { helpers } from "../../util/helpers.ts";
import type { View } from "../../../common/types.ts";
import type { BetSlip } from "./betSlip.ts";
import { TeamBar, teamUrl } from "./bookTeams.tsx";
import type { SeriesOffers } from "./offers.ts";
import { PriceCell } from "./PriceCell.tsx";

// A PLAYOFF SERIES, laid out as a game is: each team with the games it's won,
// its spread, its side of the number of games, and it to win. Under them, each
// team winning it in just so many.

type Series = View<"sportsbook">["board"]["series"][number];

const SIDES = ["away", "home"] as const;

const standing = ({ away, bestOf, home, won: [h, a] }: Series) =>
	h === 0 && a === 0
		? `Best of ${bestOf}`
		: h === a
			? `Tied ${h}-${a}`
			: `${(h > a ? home : away).abbrev} leads ${Math.max(h, a)}-${Math.min(h, a)}`;

export const SeriesLines = ({
	offers,
	series,
	slip,
}: {
	offers: SeriesOffers;
	series: Series;
	slip: BetSlip;
}) => {
	const lengths = [
		...new Set(SIDES.flatMap((side) => [...offers[side].exact.keys()])),
	].sort((a, b) => a - b);
	return (
		<article className="sb-game">
			<div className="sb-game-head">
				<a href={helpers.leagueUrl(["playoffs"])}>
					<b>{standing(series)}</b>
				</a>
				<span>Spread</span>
				<span>Games</span>
				<span>Winner</span>
			</div>
			{SIDES.map((side) => {
				const t = series[side];
				const { games, spread, winner } = offers[side];
				return (
					<div key={side} className="sb-row">
						<TeamBar
							href={teamUrl(t.tid, t.abbrev)}
							name={
								<>
									<span className="d-sm-none">{t.abbrev}</span>
									<span className="d-none d-sm-inline">{t.name}</span>
								</>
							}
							sub={`${helpers.ordinal(t.seed)} seed`}
							tid={t.tid}
							title={`${t.region} ${t.name}`}
						>
							<span className="sb-bar-pts">
								{series.won[side === "home" ? 0 : 1]}
							</span>
						</TeamBar>
						<PriceCell offer={spread} slip={slip} />
						<PriceCell offer={games} slip={slip} />
						<PriceCell offer={winner} slip={slip} />
					</div>
				);
			})}
			{lengths.length > 0 ? (
				<div className="sb-exact">
					<div className="sb-game-head">
						<b>Wins it in</b>
						{lengths.map((n) => (
							<span key={n}>{n}</span>
						))}
					</div>
					{SIDES.map((side) => {
						const { abbrev, tid } = series[side];
						return (
							<div key={side} className="sb-row">
								<TeamBar name={abbrev} tid={tid} />
								{lengths.map((n) => (
									<PriceCell
										key={n}
										offer={offers[side].exact.get(n)}
										slip={slip}
									/>
								))}
							</div>
						);
					})}
				</div>
			) : null}
		</article>
	);
};
