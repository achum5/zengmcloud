import { formatTip } from "../../../common/tipTimes.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { LiveScoreTeam } from "../LiveGames.tsx";
import { BetCoin } from "../Sportsbook/BetLink.tsx";
import { boxUrl } from "./FrontPage.tsx";
import { type GameCardGame, useBrand } from "./GameCard.tsx";
import { spreadLine } from "./spreadLine.ts";
import { recordOf, type UpcomingCardGame } from "./UpcomingCard.tsx";

// THE REST OF THE NIGHT beside its live games (LiveGame/AllLive.tsx), in the
// same scoreboard cells: the ones to come, by their tip, and the finals.

// Where a game's card is on the page.
export const gameCardId = (gid: number) => `hub-game-${gid}`;

const Teams = ({
	game,
	pts: [homePts, awayPts] = [],
}: {
	game: UpcomingCardGame | GameCardGame;
	pts?: number[];
}) => {
	const [home, away] = game.teams;
	const homeBrand = useBrand(home);
	const awayBrand = useBrand(away);
	return (
		<span className="live-score-teams">
			{(
				[
					[away, awayBrand, awayPts, homePts],
					[home, homeBrand, homePts, awayPts],
				] as const
			).map(([t, brand, pts, theirs]) => (
				<LiveScoreTeam
					key={t.tid}
					abbrev={brand.abbrev}
					imgURL={brand.logo}
					imgURLSmall={brand.smallLogo}
					pts={pts}
					record={recordOf(t)}
					trailing={pts !== undefined && theirs !== undefined && pts < theirs}
				/>
			))}
		</span>
	);
};

// (Tapped: to its card, where it's watched or simmed.)
export const ToComeScore = ({
	game,
	onClick,
}: {
	game: UpcomingCardGame;
	onClick: () => void;
}) => {
	const [home, away] = game.teams;
	const line = spreadLine(
		game.spread,
		useBrand(home).abbrev,
		useBrand(away).abbrev,
	);
	return (
		<button
			type="button"
			className="live-score"
			data-preview-game={game.gid}
			onClick={onClick}
		>
			<Teams game={game} />
			<span className="live-score-status live-score-status-quiet live-score-status-day">
				<span>
					{game.tip === undefined ? null : formatTip(game.tip)}
					{game.planned ? null : <BetCoin gid={game.gid} />}
				</span>
				{line ? <span>{line}</span> : null}
			</span>
		</button>
	);
};

export const FinalScore = ({ game }: { game: GameCardGame }) => {
	const { season } = useLocal(["season"]);
	const [home, away] = game.teams;
	const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
	return (
		<a
			className="live-score"
			href={boxUrl(
				useBrand(home).abbrev,
				home.tid,
				game.season ?? season,
				game.gid,
			)}
		>
			<Teams game={game} pts={[home.pts, away.pts]} />
			<span className="live-score-status live-score-status-quiet live-score-status-day">
				<span className="live-score-final">Final</span>
				{ot ? <span>{ot}</span> : null}
			</span>
		</a>
	);
};
