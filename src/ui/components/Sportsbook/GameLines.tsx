import { formatTip } from "../../../common/tipTimes.ts";
import type { View } from "../../../common/types.ts";
import type { LiveLine } from "../../../worker/core/sportsbook/liveGames.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import { useLiveGame, useLivePts } from "../../hooks/useLiveGames.ts";
import { Excitement } from "../Excitement.tsx";
import { bookGameUrl } from "./BetLink.tsx";
import type { BetSlip } from "./betSlip.ts";
import { TeamBar } from "./bookTeams.tsx";
import type { GameOffers } from "./offers.ts";
import { PriceCell } from "./PriceCell.tsx";

// ONE OF THE BOARD'S GAMES: its two teams, each a bar of its color with its
// spread, its side of the total and its moneyline running on from it. Being
// played, it has its clock and its score too.

export type Game = View<"sportsbook">["board"]["games"][number] | LiveLine;

const LiveClock = ({ gid }: { gid: number }) => {
	const game = useLiveGame(gid);
	return (
		<>
			<b className="sb-live">{game ? statusLines(game).join(" ") : "Live"}</b>
			<Excitement gid={gid} />
		</>
	);
};

const Score = ({ gid, side }: { gid: number; side: 0 | 1 }) => {
	const pts = useLivePts(gid);
	return <span className="sb-bar-pts">{pts?.[side]}</span>;
};

export const GameLines = ({
	college,
	game,
	live,
	offers,
	slip,
}: {
	college: boolean;
	game: Game;
	live: boolean;
	offers: GameOffers;
	slip: BetSlip;
}) => {
	const { gid } = game;
	const url = bookGameUrl(gid);
	return (
		<article className="sb-game">
			<div className="sb-game-head">
				<a href={url}>
					{live ? (
						<LiveClock gid={gid} />
					) : game.tip === undefined ? null : (
						<b>{formatTip(game.tip)} ET</b>
					)}
					<span className="sb-game-more">
						Props
						<svg className="sb-chevron" viewBox="0 0 6 10" aria-hidden>
							<path
								d="M1 1l4 4-4 4"
								fill="none"
								stroke="currentColor"
								strokeWidth="1.6"
							/>
						</svg>
					</span>
				</a>
				<span>Spread</span>
				<span>Total</span>
				<span>Money</span>
			</div>
			{(["away", "home"] as const).map((side) => {
				const t = game[side];
				const name = college ? t.region : t.name;
				const { moneyline, spread, total } = offers[side];
				return (
					<div key={side} className="sb-row">
						<TeamBar
							href={url}
							name={
								live ? (
									<>
										{/* (Room for its score on a phone.) */}
										<span className="d-sm-none">{t.abbrev}</span>
										<span className="d-none d-sm-inline">{name}</span>
									</>
								) : (
									name
								)
							}
							sub={
								<>
									{t.won}-{t.lost}
									{t.ats ? <span className="sb-ats">{t.ats} ATS</span> : null}
								</>
							}
							tid={t.tid}
							title={`${t.region} ${t.name}`}
						>
							{live ? <Score gid={gid} side={side === "home" ? 0 : 1} /> : null}
						</TeamBar>
						<PriceCell offer={spread} slip={slip} />
						<PriceCell offer={total} slip={slip} />
						<PriceCell offer={moneyline} slip={slip} />
					</div>
				);
			})}
		</article>
	);
};
